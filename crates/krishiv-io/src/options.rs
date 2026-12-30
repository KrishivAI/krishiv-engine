// SPDX-License-Identifier: Apache-2.0
//! Typed data source options (ADR 0038 values, Spark names).
//!
//! A format declares its options once in a static [`OptionSchema`]: Spark's
//! option names (matched ASCII case-insensitively, as Spark's
//! `CaseInsensitiveStringMap`), types, defaults, whether the value is a
//! secret, and the session conf a missing option falls back to
//! (`spark.sql.parquet.*`). [`OptionSchema::parse`] turns the user's
//! options into [`FormatOptions`] once, at planning.
//!
//! **Unknown options** are accepted, as in Spark, with a warning that names
//! the closest known option ("did you mean"); the ignored keys are kept for
//! `EXPLAIN`. With `krishiv.io.strictOptions=true` they are an error.
//! Options handled by the file-source framework itself
//! ([`FILE_SOURCE_OPTIONS`]) are never reported. Object-store configuration
//! (`fs.*`, resolved by the store layer from the same option map) is not a
//! format option either, but it is kept for `EXPLAIN`: non-secret values
//! print as given, secrets print redacted, and it is never an error in
//! strict mode.
//!
//! **Secrets** stay [`SecretValue`]s: `Debug` prints them redacted, and the
//! plaintext is reached only through [`FormatOptions::resolve_secret`]
//! inside `read_metadata`, `open` or `writer`.

use std::collections::BTreeMap;
use std::fmt;

use krishiv_common::config::{Config, IO_STRICT_OPTIONS};
use krishiv_common::error::{KrishivInvalidFormatOptionValue, KrishivUnknownFormatOption};
use krishiv_common::secret::{OptionValue, SecretString, SecretValue};

use crate::error::{Result, unsupported};
use crate::io::SecretResolver;
use crate::io::stores::is_store_option;
use krishiv_common::Principal;

/// Options every file source accepts, handled by the framework (listing,
/// partition discovery, corrupt/missing file handling), never by a format.
pub const FILE_SOURCE_OPTIONS: &[&str] = &[
    "path",
    "paths",
    "basePath",
    "pathGlobFilter",
    "recursiveFileLookup",
    "modifiedBefore",
    "modifiedAfter",
    "ignoreCorruptFiles",
    "ignoreMissingFiles",
    "ignoreInvalidPartitionPaths",
    "maxRecordsPerFile",
    "partitionOverwriteMode",
    "timeZone",
    // The write's idempotency key (E34): read by the session's commit log, never by a format.
    "krishiv.write.idempotencyKey",
];

/// The type of an option value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionKind {
    /// `true` / `false`, case-insensitive, trimmed.
    Bool,
    /// `true` / `false` as Scala's `toBoolean` reads them (the JSON flags,
    /// CSV `multiLine` and `enableDateTimeParsingFallback`): Java's
    /// `equalsIgnoreCase`, not trimmed; anything else is
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` (Spark: a plain
    /// `IllegalArgumentException`).
    ToBoolean,
    /// `true` / `false` as `CSVOptions.getBool` reads them: lower-cased,
    /// not trimmed; anything else is `_LEGACY_ERROR_TEMP_2147`.
    GetBool,
    /// `true` / `false` as a data source's `DataSourceOptions` cast reads
    /// them (Avro's flags): Java's `equalsIgnoreCase`, not trimmed; anything
    /// else is `STDS_INVALID_OPTION_VALUE.WITH_MESSAGE`.
    SourceBoolean,
    /// An integer within `min..=max`.
    Int {
        /// Smallest value.
        min: i64,
        /// Largest value.
        max: i64,
    },
    /// Any string.
    String,
    /// One of the listed values, case-insensitive, stored in the listed spelling.
    Enum(&'static [&'static str]),
    /// A secret (an encryption key, a password): never printed.
    Secret,
}

impl OptionKind {
    /// Whether the value is a boolean (any of the three readings).
    #[must_use]
    pub const fn is_bool(self) -> bool {
        matches!(
            self,
            Self::Bool | Self::ToBoolean | Self::GetBool | Self::SourceBoolean
        )
    }
}

/// The default of an option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionDefault {
    /// No default: the option is unset unless given.
    None,
    /// No default, and the session conf counts only when it is set, never
    /// its registry default: an option that says whether the user chose
    /// (`krishiv.io.text.javaCharsets`, which decides over
    /// `spark.sql.legacy.javaCharsets` only when set). `otherwise` names the
    /// option that decides when this one is unset: a plan carries that
    /// option's value under this name, so a worker's own setting of it
    /// cannot overrule the driver ([`OptionSchema::with_conf_fallbacks`]).
    WhenSet {
        /// The option read when this one is unset.
        otherwise: &'static str,
    },
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A string or enum value.
    Str(&'static str),
}

/// One option of a format.
#[derive(Debug, Clone, Copy)]
pub struct OptionSpec {
    /// Spark's name, e.g. `mergeSchema`.
    pub name: &'static str,
    /// The value type.
    pub kind: OptionKind,
    /// The default when neither the option nor its session conf is set.
    pub default: OptionDefault,
    /// The session conf used when the option is not given, e.g.
    /// `spark.sql.parquet.mergeSchema`.
    pub conf_fallback: Option<&'static str>,
    /// Whether the value changes how file metadata decodes (a footer
    /// decryption key, the compression suffix rules): its fingerprint joins
    /// the metadata cache key.
    pub metadata_key: bool,
    /// One-line description.
    pub doc: &'static str,
}

/// The options of one format.
#[derive(Debug)]
pub struct OptionSchema {
    /// The format's name, for messages.
    pub format: &'static str,
    /// The options.
    pub options: &'static [OptionSpec],
}

/// A non-fatal problem found while parsing options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptionWarning {
    /// The option is not known to the format; it is ignored.
    Unknown {
        /// The key as given.
        key: String,
        /// The closest known option, if one is close.
        suggestion: Option<&'static str>,
    },
}

impl fmt::Display for OptionWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown { key, suggestion } => {
                write!(f, "option {key} is not known and is ignored")?;
                if let Some(s) = suggestion {
                    write!(f, "; did you mean {s}?")?;
                }
                Ok(())
            }
        }
    }
}

/// A parsed option value.
#[derive(Clone, PartialEq, Eq)]
enum Value {
    Bool(bool),
    Int(i64),
    Str(String),
    Secret(SecretValue),
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bool(b) => b.fmt(f),
            Self::Int(i) => i.fmt(f),
            Self::Str(s) => s.fmt(f),
            // `SecretValue`'s Display never prints plaintext.
            Self::Secret(s) => write!(f, "{s}"),
        }
    }
}

/// The parsed options of one scan or write: typed, defaults applied.
#[derive(Clone)]
pub struct FormatOptions {
    schema: &'static OptionSchema,
    values: BTreeMap<&'static str, Value>,
    ignored: Vec<String>,
    /// The ignored `parquet.bloom.filter.enabled[#column]` options that are
    /// `true`, with their column: a write that encrypts must refuse them.
    bloom_filters: Vec<(String, Option<String>)>,
    write_seed: Option<String>,
    unknown_fields_error: bool,
    columns_by_header: bool,
    /// The per-read `ignoreCorruptFiles` and `ignoreMissingFiles` options,
    /// when given: they take precedence over the session conf
    /// ([`crate::ScanOptions::for_read`]), as Spark's `FileSourceOptions`.
    file_source: FileSourceFlags,
}

/// The framework options of [`FILE_SOURCE_OPTIONS`] that change how a read
/// treats a file it cannot read; `None` when the read leaves the session
/// conf in charge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FileSourceFlags {
    ignore_corrupt_files: Option<bool>,
    ignore_missing_files: Option<bool>,
}

/// The column of a `parquet.bloom.filter.enabled[#column]` option, `Some(None)`
/// without one; `None` for any other option.
fn bloom_filter(key: &str) -> Option<Option<String>> {
    const ENABLED: &str = "parquet.bloom.filter.enabled";
    let (name, column) = match key.split_once('#') {
        Some((name, column)) => (name, Some(column.to_owned())),
        None => (key, None),
    };
    name.eq_ignore_ascii_case(ENABLED).then_some(column)
}

impl fmt::Debug for FormatOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FormatOptions")
            .field("format", &self.schema.format)
            .field("values", &self.values)
            .field("ignored", &self.ignored)
            .field("write_seed", &self.write_seed)
            .field("unknown_fields_error", &self.unknown_fields_error)
            .field("columns_by_header", &self.columns_by_header)
            .field("file_source", &self.file_source)
            .finish()
    }
}

impl FormatOptions {
    /// Whether `other` reads as these options do: the same format and the
    /// same values (session fallbacks included) and ignored options.
    pub(crate) fn same_read(&self, other: &Self) -> bool {
        std::ptr::eq(self.schema, other.schema)
            && self.values == other.values
            && self.ignored == other.ignored
            && self.file_source == other.file_source
            && self.unknown_fields_error == other.unknown_fields_error
            && self.columns_by_header == other.columns_by_header
    }
}

/// The option that says what a read does with a record it cannot decode.
pub const ON_BAD_RECORD: &str = "onBadRecord";

/// The [`ON_BAD_RECORD`] option of a format that also has a `mode` option:
/// [`OptionSchema::parse`] sets `mode` from it.
#[must_use]
pub fn on_bad_record_spec() -> OptionSpec {
    OptionSpec {
        name: ON_BAD_RECORD,
        kind: OptionKind::Enum(&["fail", "skip", "dead_letter"]),
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc: "What a read does with a malformed record: `fail` stops the query, `skip` drops the record and counts it in the scan's `scan_bad_records` metric, `dead_letter` drops and counts it too and writes it to the table `<target>__bad` with the reason (only for a query that writes a table). Not together with `mode`; unset, `mode` decides.",
    }
}

impl OptionSchema {
    /// The spec of `name` (case-insensitive).
    #[must_use]
    pub fn spec(&self, name: &str) -> Option<&'static OptionSpec> {
        self.options
            .iter()
            .find(|o| o.name.eq_ignore_ascii_case(name))
    }

    /// Parses `user` options against this schema, with `session` for conf
    /// fallbacks and `krishiv.io.strictOptions`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value of the wrong type;
    /// `KRISHIV_UNKNOWN_FORMAT_OPTION` for an unknown option in strict mode.
    pub fn parse(
        &'static self,
        user: &BTreeMap<String, OptionValue>,
        session: &Config,
    ) -> Result<(FormatOptions, Vec<OptionWarning>)> {
        let strict = session
            .get(&IO_STRICT_OPTIONS)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(false);
        let mut values = BTreeMap::new();
        let mut ignored = Vec::new();
        let mut bloom_filters = Vec::new();
        let mut warnings = Vec::new();
        let mut file_source = FileSourceFlags::default();
        for (key, value) in user {
            if let Some(spec) = self.spec(key) {
                // A format that declares a framework flag itself (CSV and
                // JSON declare `ignoreCorruptFiles` for inference) reads it
                // as the framework does and still gives the scan its
                // per-read value.
                let typed = match self.file_source_flag(&mut file_source, key, value)? {
                    Some(b) => Value::Bool(b),
                    None => self.typed(spec, key, value)?,
                };
                values.insert(spec.name, typed);
            } else if is_store_option(key) {
                // Object-store configuration (`fs.s3a.*`, `fs.gs.*`,
                // `fs.azure.*`): resolved by the store layer from the same
                // option map, never a format option and never an error,
                // even in strict mode. Kept for `EXPLAIN` as `key=value`:
                // `OptionValue`'s `Display` prints plain values as given
                // and secrets redacted, so only non-secrets are visible.
                ignored.push(format!("{key}={value}"));
            } else if self
                .file_source_flag(&mut file_source, key, value)?
                .is_none()
                && !FILE_SOURCE_OPTIONS
                    .iter()
                    .any(|o| o.eq_ignore_ascii_case(key))
            {
                let suggestion = self.closest(key);
                if strict {
                    return Err(KrishivUnknownFormatOption {
                        option: format!("\"{key}\""),
                        format: format!("\"{}\"", self.format),
                        suggestion: suggestion
                            .map(|s| format!(" Did you mean \"{s}\"?"))
                            .unwrap_or_default(),
                    }
                    .into());
                }
                let w = OptionWarning::Unknown {
                    key: key.clone(),
                    suggestion,
                };
                tracing::warn!(format = self.format, "{w}");
                warnings.push(w);
                if value.to_string().trim().eq_ignore_ascii_case("true") {
                    bloom_filters.extend(bloom_filter(key).map(|c| (key.clone(), c)));
                }
                ignored.push(key.clone());
            }
        }
        self.bad_record_mode(&mut values)?;
        for spec in self.options {
            if values.contains_key(spec.name) {
                continue;
            }
            let fallback = spec
                .conf_fallback
                .and_then(|k| conf_value_of(spec, session, k));
            if let Some(raw) = fallback {
                // A boolean conf is trimmed (`booleanConf`), an option not.
                let raw = if spec.kind.is_bool() {
                    raw.trim().to_owned()
                } else {
                    raw
                };
                let v = OptionValue::from_user(spec.name, raw);
                values.insert(spec.name, self.typed(spec, spec.name, &v)?);
            } else if let Some(v) = default_value(spec.default) {
                values.insert(spec.name, v);
            }
        }
        Ok((
            FormatOptions {
                schema: self,
                values,
                ignored,
                bloom_filters,
                write_seed: None,
                unknown_fields_error: false,
                columns_by_header: false,
                file_source,
            },
            warnings,
        ))
    }

    /// `user` without the options named as their own session conf
    /// (`spark.sql.timeType.enabled`, `krishiv.io.text.timeNanos`, CSV's
    /// `spark.sql.csv.parser.columnPruning.enabled`). Spark reads those from
    /// `SQLConf` only and ignores a read or write option of that name, so
    /// the session value (or the plan-carried one, see
    /// [`Self::with_conf_fallbacks`]) decides. Call it where user options
    /// enter a query, before [`Self::parse`] or `with_conf_fallbacks`.
    #[must_use]
    pub fn without_session_confs<'a>(
        &self,
        user: &'a BTreeMap<String, OptionValue>,
    ) -> std::borrow::Cow<'a, BTreeMap<String, OptionValue>> {
        let session_only = |k: &str| {
            self.options
                .iter()
                .any(|s| s.conf_fallback == Some(s.name) && s.name.eq_ignore_ascii_case(k))
        };
        if !user.keys().any(|k| session_only(k)) {
            return std::borrow::Cow::Borrowed(user);
        }
        std::borrow::Cow::Owned(
            user.iter()
                .filter(|(k, _)| !session_only(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        )
    }

    /// `user` with the value `session` gives each conf fallback the user
    /// did not set (case-insensitive), written as if the user had set it.
    /// A plan built on the driver carries these options, so a worker
    /// parsing them against its own configuration reads the session's
    /// values (`spark.sql.binaryOutputStyle`, the session time zone, a
    /// Parquet codec), never the worker's. Secret options are left out.
    ///
    /// Every fallback of the schema is carried, read-side ones too, so a
    /// worker running in strict mode (`krishiv.io.strictOptions`) must
    /// know every option a newer driver's schema has. A fallback key that
    /// is not in the config registry and is unset on the driver is not
    /// carried: a worker that sets it reads its own value (today all such
    /// keys are read-side only). A [`OptionDefault::WhenSet`] option unset
    /// on the driver is carried with the value of the option it defers to,
    /// which is the driver's decision.
    #[must_use]
    pub fn with_conf_fallbacks(
        &self,
        user: &BTreeMap<String, OptionValue>,
        session: &Config,
    ) -> BTreeMap<String, OptionValue> {
        let mut out = user.clone();
        for spec in self.options {
            let Some(conf) = spec.conf_fallback else {
                continue;
            };
            if spec.kind == OptionKind::Secret
                || user.keys().any(|k| k.eq_ignore_ascii_case(spec.name))
            {
                continue;
            }
            if let Some(raw) = conf_value_of(spec, session, conf) {
                // Spark trims a boolean conf (`booleanConf`), but an option
                // is not trimmed (`toBoolean`): carry the conf as it reads.
                let raw = if spec.kind.is_bool() {
                    raw.trim().to_owned()
                } else {
                    raw
                };
                out.insert(spec.name.to_owned(), OptionValue::from_user(spec.name, raw));
            }
        }
        for spec in self.options {
            let OptionDefault::WhenSet { otherwise } = spec.default else {
                continue;
            };
            if out.keys().any(|k| k.eq_ignore_ascii_case(spec.name)) {
                continue;
            }
            let decided = out
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(otherwise))
                .map(|(_, v)| v.clone());
            if let Some(v) = decided {
                out.insert(spec.name.to_owned(), v);
            }
        }
        out
    }

    fn typed(&self, spec: &OptionSpec, key: &str, value: &OptionValue) -> Result<Value> {
        if spec.kind == OptionKind::Secret {
            return Ok(Value::Secret(match value {
                OptionValue::Secret(s) => s.clone(),
                // A secret option given as a plain value or URL is still a
                // secret: never keep its text printable.
                other => SecretValue::Inline(SecretString::new(match other {
                    OptionValue::Url(u) => u.expose_secret().expose_secret().to_owned(),
                    OptionValue::Plain(p) => p.clone(),
                    OptionValue::Secret(_) => String::new(),
                })),
            }));
        }
        let Some(raw) = value.as_plain() else {
            return Err(self.invalid(key, "<secret>", "a secret is not allowed here"));
        };
        let s = raw.trim();
        match spec.kind {
            OptionKind::Bool => {
                if s.eq_ignore_ascii_case("true") {
                    Ok(Value::Bool(true))
                } else if s.eq_ignore_ascii_case("false") {
                    Ok(Value::Bool(false))
                } else {
                    Err(self.invalid(key, raw, "expected `true` or `false`"))
                }
            }
            OptionKind::ToBoolean => {
                krishiv_kernels::text::option_to_boolean(self.format, spec.name, raw)
                    .map(Value::Bool)
            }
            OptionKind::GetBool => {
                krishiv_kernels::text::option_get_bool(spec.name, raw).map(Value::Bool)
            }
            OptionKind::SourceBoolean => {
                krishiv_kernels::text::option_source_boolean(spec.name, raw).map(Value::Bool)
            }
            OptionKind::Int { min, max } => s
                .parse::<i64>()
                .ok()
                .filter(|v| (min..=max).contains(v))
                .map(Value::Int)
                .ok_or_else(|| {
                    self.invalid(key, raw, &format!("expected an integer in {min}..={max}"))
                }),
            OptionKind::String => Ok(Value::Str(raw.to_owned())),
            OptionKind::Enum(allowed) => allowed
                .iter()
                .find(|a| a.eq_ignore_ascii_case(s))
                .map(|a| Value::Str((*a).to_owned()))
                .ok_or_else(|| {
                    self.invalid(key, raw, &format!("expected one of {}", allowed.join(", ")))
                }),
            OptionKind::Secret => Err(self.invalid(key, raw, "unreachable")),
        }
    }

    /// Records `key` in `flags` when it is a per-read framework flag
    /// (`ignoreCorruptFiles`, `ignoreMissingFiles`) and returns its value;
    /// `None` for any other key.
    fn file_source_flag(
        &self,
        flags: &mut FileSourceFlags,
        key: &str,
        value: &OptionValue,
    ) -> Result<Option<bool>> {
        let slot = if key.eq_ignore_ascii_case("ignoreCorruptFiles") {
            &mut flags.ignore_corrupt_files
        } else if key.eq_ignore_ascii_case("ignoreMissingFiles") {
            &mut flags.ignore_missing_files
        } else {
            return Ok(None);
        };
        let b = self.flag(key, value)?;
        *slot = Some(b);
        Ok(Some(b))
    }

    /// A boolean framework option (`ignoreCorruptFiles`, `ignoreMissingFiles`),
    /// read as Spark's `FileSourceOptions` does (Scala's `toBoolean`): any
    /// case, but not trimmed, so `" true "` is refused (Spark 4.2.0:
    /// `IllegalArgumentException: For input string: " true "`). The SQL conf
    /// of the same name is trimmed, as Spark's `booleanConf` is: `parse`'s
    /// own fallback reads it through `typed`, and `with_conf_fallbacks`
    /// carries a boolean conf trimmed.
    fn flag(&self, key: &str, value: &OptionValue) -> Result<bool> {
        let Some(raw) = value.as_plain() else {
            return Err(self.invalid(key, "<secret>", "a secret is not allowed here"));
        };
        match raw {
            s if s.eq_ignore_ascii_case("true") => Ok(true),
            s if s.eq_ignore_ascii_case("false") => Ok(false),
            _ => Err(self.invalid(key, raw, "expected `true` or `false`")),
        }
    }

    /// Turns `onBadRecord` into the `mode` the decoders read. `values` holds
    /// only what the caller set, so a `mode` in it was set by the caller too:
    /// the two together are refused, also when they agree.
    fn bad_record_mode(&self, values: &mut BTreeMap<&'static str, Value>) -> Result<()> {
        let Some(Value::Str(action)) = values.get(ON_BAD_RECORD) else {
            return Ok(());
        };
        if values.contains_key("mode") {
            return Err(self.invalid(
                ON_BAD_RECORD,
                action,
                "it cannot be set together with the option \"mode\"; set one of the two",
            ));
        }
        let mode = if action == "fail" {
            "FAILFAST"
        } else {
            "DROPMALFORMED"
        };
        values.insert("mode", Value::Str(mode.to_owned()));
        Ok(())
    }

    fn invalid(&self, key: &str, value: &str, reason: &str) -> krishiv_common::error::KrishivError {
        KrishivInvalidFormatOptionValue {
            value: format!("'{value}'"),
            option: format!("\"{key}\""),
            format: format!("\"{}\"", self.format),
            reason: reason.to_owned(),
        }
        .into()
    }

    /// The known option closest to `key` (case-insensitive edit distance at
    /// most 2, or a third of the key's length).
    fn closest(&self, key: &str) -> Option<&'static str> {
        let key = key.to_ascii_lowercase();
        self.options
            .iter()
            .map(|o| o.name)
            .chain(FILE_SOURCE_OPTIONS.iter().copied())
            .map(|n| (edit_distance(&key, &n.to_ascii_lowercase()), n))
            .filter(|(d, _)| *d <= 2.max(key.len() / 3))
            .min_by_key(|(d, _)| *d)
            .map(|(_, n)| n)
    }
}

/// The session's value of `spec`'s fallback `key`: only a set one for
/// [`OptionDefault::WhenSet`].
fn conf_value_of(spec: &OptionSpec, session: &Config, key: &str) -> Option<String> {
    if matches!(spec.default, OptionDefault::WhenSet { .. })
        && let Some(entry) = krishiv_common::config::lookup(key)
        && !session.is_set(entry)
    {
        return None;
    }
    conf_value(session, key)
}

/// The session value of `key`: a registered key (or Spark alias) through the
/// registry, any other key as given.
fn conf_value(session: &Config, key: &str) -> Option<String> {
    match krishiv_common::config::lookup(key) {
        Some(entry) => session.get(entry).map(ToString::to_string),
        None => session.get_unregistered(key).map(str::to_owned),
    }
}

/// Joins option `name` to fingerprint material: only the value's keyed
/// fingerprint, so no plaintext copy is left in an unzeroed buffer.
fn push_material(material: &mut String, name: &str, text: &SecretString) {
    material.push_str(&format!(
        "{}:{}:{:?};",
        name.len(),
        name,
        text.fingerprint()
    ));
}

fn default_value(d: OptionDefault) -> Option<Value> {
    match d {
        OptionDefault::None | OptionDefault::WhenSet { .. } => None,
        OptionDefault::Bool(b) => Some(Value::Bool(b)),
        OptionDefault::Int(i) => Some(Value::Int(i)),
        OptionDefault::Str(s) => Some(Value::Str(s.to_owned())),
    }
}

/// Levenshtein distance over bytes.
fn edit_distance(a: &str, b: &str) -> usize {
    let b = b.as_bytes();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.bytes().enumerate() {
        let mut cur = Vec::with_capacity(b.len() + 1);
        cur.push(i + 1);
        for (j, cb) in b.iter().enumerate() {
            let sub = prev[j] + usize::from(ca != *cb);
            cur.push(sub.min(prev[j + 1] + 1).min(cur[j] + 1));
        }
        prev = cur;
    }
    prev[b.len()]
}

impl FormatOptions {
    /// The options of `schema` with every default applied (no user options,
    /// no session conf).
    #[must_use]
    pub fn defaults(schema: &'static OptionSchema) -> Self {
        let values = schema
            .options
            .iter()
            .filter_map(|o| default_value(o.default).map(|v| (o.name, v)))
            .collect();
        Self {
            schema,
            values,
            ignored: Vec::new(),
            bloom_filters: Vec::new(),
            write_seed: None,
            unknown_fields_error: false,
            columns_by_header: false,
            file_source: FileSourceFlags::default(),
        }
    }

    /// The per-read `ignoreCorruptFiles` option, when given.
    #[must_use]
    pub fn ignore_corrupt_files(&self) -> Option<bool> {
        self.file_source.ignore_corrupt_files
    }

    /// The per-read `ignoreMissingFiles` option, when given.
    #[must_use]
    pub fn ignore_missing_files(&self) -> Option<bool> {
        self.file_source.ignore_missing_files
    }

    /// These options for the write of one file, seeded with `seed`: text
    /// unique to the file (its job UUID, task and file number). Formats
    /// that need per-file entropy (Avro's sync marker) derive it from the
    /// seed, so it stays reproducible for a job and unpredictable to the
    /// rows' authors.
    #[must_use]
    pub fn with_write_seed(mut self, seed: impl Into<String>) -> Self {
        self.write_seed = Some(seed.into());
        self
    }

    /// The seed of the file being written, if the write has one (see
    /// [`Self::with_write_seed`]).
    #[must_use]
    pub fn write_seed(&self) -> Option<&str> {
        self.write_seed.as_deref()
    }

    /// These options for a read that fails with
    /// `KRISHIV_UNKNOWN_FIELD_IN_RECORD` at a record with a field the table
    /// schema does not have, when `on`; off by default, as Spark ignores such
    /// a field. The JSON reader checks every record, the CSV reader each file's
    /// first record: its header, or without one its number of values. For
    /// Parquet, Avro and ORC the schema of each file is checked.
    #[must_use]
    pub fn with_unknown_fields_error(mut self, on: bool) -> Self {
        self.unknown_fields_error = on;
        self
    }

    /// Whether the read fails at a field the table schema does not have (see
    /// [`Self::with_unknown_fields_error`]).
    #[must_use]
    pub fn unknown_fields_error(&self) -> bool {
        self.unknown_fields_error
    }

    /// These options for a CSV read with a header that finds each column by
    /// its name in the file's header, when `on`: a column the header does not
    /// have is null, and inference joins the columns of all headers by name.
    /// Off by default, as Spark reads CSV columns by position.
    /// A stream whose schema gains columns needs it, as its files have
    /// different headers.
    #[must_use]
    pub fn with_columns_by_header(mut self, on: bool) -> Self {
        self.columns_by_header = on;
        self
    }

    /// Whether CSV columns are found by their header names (see
    /// [`Self::with_columns_by_header`]).
    #[must_use]
    pub fn columns_by_header(&self) -> bool {
        self.columns_by_header
    }

    /// The Parquet Bloom filters that were asked for (and are not written):
    /// the option and its column, `None` for the default of all columns.
    pub(crate) fn bloom_filters(&self) -> &[(String, Option<String>)] {
        &self.bloom_filters
    }

    /// The schema these options were parsed with.
    #[must_use]
    pub fn schema(&self) -> &'static OptionSchema {
        self.schema
    }

    /// A boolean option (`None` when unset or of another type).
    #[must_use]
    pub fn bool(&self, name: &str) -> Option<bool> {
        match self.values.get(self.schema.spec(name)?.name)? {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// An integer option.
    #[must_use]
    pub fn int(&self, name: &str) -> Option<i64> {
        match self.values.get(self.schema.spec(name)?.name)? {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// A string or enum option.
    #[must_use]
    pub fn str(&self, name: &str) -> Option<&str> {
        match self.values.get(self.schema.spec(name)?.name)? {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }

    /// Whether the secret option `name` is set.
    #[must_use]
    pub fn has_secret(&self, name: &str) -> bool {
        self.schema
            .spec(name)
            .is_some_and(|s| matches!(self.values.get(s.name), Some(Value::Secret(_))))
    }

    /// The plaintext of the secret option `name`, resolving a
    /// `secret('scope', 'key')` reference through `secrets`. Call only
    /// inside `read_metadata`, `open` or `writer`, and drop the result
    /// with the decoder or encoder.
    ///
    /// # Errors
    /// What the resolver returns for a reference it cannot resolve.
    pub async fn resolve_secret(
        &self,
        name: &str,
        principal: &Principal,
        secrets: &dyn SecretResolver,
    ) -> Result<Option<SecretString>> {
        let Some(spec) = self.schema.spec(name) else {
            return Ok(None);
        };
        match self.values.get(spec.name) {
            Some(Value::Secret(SecretValue::Inline(s))) => Ok(Some(s.clone())),
            Some(Value::Secret(SecretValue::Reference { scope, key })) => {
                secrets.resolve(principal, scope, key).await.map(Some)
            }
            _ => Ok(None),
        }
    }

    /// The fingerprint of every option that changes how metadata decodes
    /// ([`OptionSpec::metadata_key`]), or `None` when none is set: joined to
    /// the metadata cache key so another key never hits an entry, without
    /// storing plaintext.
    ///
    /// # Errors
    /// What the resolver returns for a reference it cannot resolve.
    pub async fn metadata_fingerprint(
        &self,
        principal: &Principal,
        secrets: &dyn SecretResolver,
    ) -> Result<Option<[u8; 16]>> {
        let mut material = String::new();
        let mut any = false;
        for spec in self.schema.options.iter().filter(|o| o.metadata_key) {
            let text = match self.values.get(spec.name) {
                None => continue,
                Some(Value::Secret(_)) => {
                    match self.resolve_secret(spec.name, principal, secrets).await? {
                        Some(s) => s,
                        None => continue,
                    }
                }
                Some(other) => SecretString::new(format!("{other:?}")),
            };
            any = true;
            push_material(&mut material, spec.name, &text);
        }
        Ok(any.then(|| SecretString::new(material).fingerprint()))
    }

    /// [`Self::metadata_fingerprint`] without a resolver, or `None` when a
    /// metadata key holds a `secret('scope', 'key')` reference, which only
    /// a resolver can read.
    #[must_use]
    pub fn metadata_fingerprint_now(&self) -> Option<Option<[u8; 16]>> {
        let mut material = String::new();
        let mut any = false;
        for spec in self.schema.options.iter().filter(|o| o.metadata_key) {
            let text = match self.values.get(spec.name) {
                None => continue,
                Some(Value::Secret(SecretValue::Inline(s))) => s.clone(),
                Some(Value::Secret(_)) => return None,
                Some(other) => SecretString::new(format!("{other:?}")),
            };
            any = true;
            push_material(&mut material, spec.name, &text);
        }
        Some(any.then(|| SecretString::new(material).fingerprint()))
    }

    /// Options given but not known to the format (shown by `EXPLAIN`),
    /// including object-store configuration (`fs.*`) kept as `key=value`
    /// with secrets redacted.
    #[must_use]
    pub fn ignored(&self) -> &[String] {
        &self.ignored
    }
}

/// A [`SecretResolver`] that resolves nothing: secret references need the
/// `SecretProvider` of ADR 0036 R12 (P4).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct NoSecrets;

impl SecretResolver for NoSecrets {
    fn resolve<'a>(
        &'a self,
        _principal: &'a Principal,
        _scope: &'a str,
        _key: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<SecretString>> {
        Box::pin(async {
            Err(unsupported(
                "secret('scope', 'key') references in file options",
            ))
        })
    }
}
