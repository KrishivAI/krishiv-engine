// SPDX-License-Identifier: Apache-2.0
//! Session configuration: Spark's `spark.conf`.

use std::sync::{Arc, PoisonError, RwLock};

use krishiv_common::config::{
    ANSI_ENABLED, Config, ConfigEntry, ConfigValue, CoreType, IO_JSON_EXACT_STRINGS,
    IO_JSON_SORT_KEYS, IO_JSON_SURROGATES, IO_PARQUET_INFER_EMPTY_FILES,
    IO_PARQUET_VARIANT_ANNOTATE, IO_PARQUET_VARIANT_FIELD_STATISTICS, IO_PARQUET_VARIANT_SHRED,
    IO_TEXT_COMPRESSION_SUFFIXES, IO_TEXT_INFER_TIME, IO_TEXT_JAVA_CHARSETS,
    IO_TEXT_SECOND_OFFSETS, IO_TEXT_TIME_NANOS, LEGACY_CODING_ERROR_ACTION, LEGACY_JAVA_CHARSETS,
    LEGACY_TIME_PARSER_POLICY, PYTHON_UDTF_ARROW_ENABLED, SESSION_TIME_ZONE, SPARK_DOC_ROOT, Scope,
    VARIANT_PUSH_INTO_SCAN, ValueType, lookup,
};
use krishiv_common::error::{
    CannotModifyConfig, CannotModifyStaticConfig, CatalogNotFound,
    InvalidConfValueOutOfRangeOfOptions, InvalidConfValueRequirement, InvalidConfValueTimeZone,
    InvalidConfValueTypeMismatch, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_common::redact::{REDACTED, is_redacted_option, is_redacted_setting};
use krishiv_kernels::cast::FixedOffset;
use krishiv_kernels::datetime::{resolve_zone, zone_id};
use krishiv_plan::analyzer::SparkProfile;

/// The session's default of the `maxRecordsPerFile` write option
/// (`SQLConf.MAX_RECORDS_PER_FILE`; a value not above 0 is no limit).
pub(crate) const MAX_RECORDS_PER_FILE_CONF: &str = "spark.sql.files.maxRecordsPerFile";

/// Session-scope keys fixed when the session is built (its memory pool): `SET` of one fails like
/// a static config, a builder option sets it. Every other session-scope key is read per query, so
/// `SET` takes it, whatever its prefix (SQL-23: the `krishiv.io.*` format-option fallbacks and
/// `krishiv.io.prefetchBytes` are read from each query's configuration snapshot).
const SESSION_BUILD_TIME: &[&str] = &["krishiv.session.memoryLimit"];

/// The configuration a statement started with.
#[derive(Debug, Clone)]
pub(crate) struct StatementSettings {
    /// The keys that are set, with no default of the session's Spark profile: what `${..}`
    /// substitution reads.
    pub(crate) set: Arc<Config>,
    /// What a query reads ([`ConfStore::query_snapshot`]).
    pub(crate) query: Arc<Config>,
    /// The version both are of.
    pub(crate) version: u64,
}

/// The configuration of a session, shared by its clones. Queries read an
/// immutable snapshot ([`Self::snapshot`]).
#[derive(Debug)]
pub(crate) struct ConfStore {
    /// The configuration and its version, bumped on every change: analysis
    /// results are reused only within one version. One lock holds both, so
    /// a snapshot never pairs a configuration with another one's version.
    current: RwLock<(Arc<Config>, u64)>,
    /// The configuration the session was built with: `RESET` restores it,
    /// so values from the builder survive resets as Spark's startup values
    /// do (static entries never change at runtime either way).
    initial: Config,
    /// The default of `spark.sql.session.timeZone`, read once when the
    /// session is built (see [`local_zone`]).
    local_zone: Arc<str>,
    /// Whether the catalog declaration keys are startup only (a server runtime, design P3-T067
    /// §2.2, decisions 1 and 7): set when the session is built, never changed.
    pub(crate) static_catalogs: bool,
    /// The catalogs a `spark.sql.defaultCatalog` is checked against, set when the session is built. `None`
    /// for a store that belongs to no session: its catalogs are not known, so nothing is checked.
    pub(crate) start_catalog: Option<Arc<StartCatalog>>,
    /// The session's Spark profile: the default of an entry whose Spark default differs by release
    /// ([`profile_default`]).
    profile: SparkProfile,
}

/// Spark's name of the catalog a session starts in.
pub(crate) const DEFAULT_CATALOG: &str = "spark.sql.defaultCatalog";

/// The catalog a session started in and the others it sees.
#[derive(Debug)]
pub(crate) struct StartCatalog {
    pub(crate) start: String,
    pub(crate) visible: Vec<String>,
}

impl StartCatalog {
    /// Refuses a `spark.sql.defaultCatalog` that would be ignored: a session's start catalog is
    /// chosen when it is built. Spark takes any name and fails at the first use of the catalog.
    fn check(&self, name: &str) -> Result<(), KrishivError> {
        if self.start.eq_ignore_ascii_case(name) {
            return Ok(());
        }
        if name.eq_ignore_ascii_case(crate::catalog::CATALOG)
            || self.visible.iter().any(|c| c.eq_ignore_ascii_case(name))
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "changing {DEFAULT_CATALOG} to `{}` in a running session (run `USE` with the \
                     catalog's name, or set it when the session is built)",
                    name.replace('`', "``")
                ),
            }
            .into());
        }
        Err(default_catalog_not_found(name))
    }
}

/// `CATALOG_NOT_FOUND` for a `spark.sql.defaultCatalog` that names no catalog.
pub(crate) fn default_catalog_not_found(name: &str) -> KrishivError {
    CatalogNotFound {
        catalog_name: krishiv_common::names::to_sql_id(name)
            .unwrap_or_else(|_| format!("`{}`", name.replace('`', "``"))),
        config: format!("\"spark.sql.catalog.{name}\""),
    }
    .into()
}

/// The entries whose Spark default differs by release ([`profile_default`]).
static PROFILE_KEYS: [&ConfigEntry; 18] = [
    &ANSI_ENABLED,
    &PYTHON_UDTF_ARROW_ENABLED,
    &IO_TEXT_TIME_NANOS,
    &IO_TEXT_INFER_TIME,
    &IO_TEXT_SECOND_OFFSETS,
    &IO_PARQUET_INFER_EMPTY_FILES,
    &IO_TEXT_COMPRESSION_SUFFIXES,
    &IO_PARQUET_VARIANT_ANNOTATE,
    &IO_PARQUET_VARIANT_SHRED,
    &IO_PARQUET_VARIANT_FIELD_STATISTICS,
    &IO_TEXT_JAVA_CHARSETS,
    &IO_JSON_EXACT_STRINGS,
    &IO_JSON_SURROGATES,
    &IO_JSON_SORT_KEYS,
    &LEGACY_JAVA_CHARSETS,
    &LEGACY_CODING_ERROR_ACTION,
    &LEGACY_TIME_PARSER_POLICY,
    &VARIANT_PUSH_INTO_SCAN,
];

/// The default of `entry` under `profile` where Spark's differs by release from the registry's (Spark 4.2's):
/// `spark.sql.ansi.enabled` is `false` before 4.0 (`SQLConf.scala`: `SPARK_ANSI_SQL_MODE == "true"` at v3.5.6 and
/// v3.5.10, `!= "false"` at v4.0.0; Krishiv does not read that variable), and
/// `spark.sql.execution.pythonUDTF.arrow.enabled` is `false` before 4.2 (v3.5.6, v4.0.0 and v4.1.0; `true` at
/// v4.2.0); the text-file `TIME` switches are `false` before 4.3, and `spark.sql.files.supportSecondOffsetFormat`
/// before 4.0; `spark.sql.parquet.variant.annotateLogicalType.enabled` came in 4.1 (Spark 4.0.0 writes no `VARIANT`
/// annotation and its readers fail on one), so it is `false` before 4.1.
fn profile_default(entry: &ConfigEntry, profile: SparkProfile) -> Option<ConfigValue> {
    // Spark 4.2 reads a `TIME` of a CSV or JSON file in the default grammar as microseconds; 4.3 keeps
    // nanoseconds (a `timeFormat` pattern keeps every digit in both). Only 4.3's text inference gives `TIME`.
    // Which suffixes name a text file's codec: 3.5 knows the lower-case ones, 4.0 any case, 4.1
    // `.gzip`, `.zst` and `.zstd` too (the registry's default).
    if entry.key == IO_TEXT_COMPRESSION_SUFFIXES.key {
        let rules = match profile {
            SparkProfile::V3_5 => "exact",
            SparkProfile::V4_0 => "anyCase",
            _ => return None,
        };
        return Some(ConfigValue::String(rules.into()));
    }
    // Spark 3.5 takes any Java charset name for a CSV or JSON file; from 4.0 only Spark's own.
    if entry.key == IO_TEXT_JAVA_CHARSETS.key {
        return (profile < SparkProfile::V4_0).then_some(ConfigValue::Bool(true));
    }
    // Spark up to 4.1 reads an encoded surrogate in a JSON file (3.5.7, 4.0.0 and 4.1.0 runs; 4.2.1 does not).
    if entry.key == IO_JSON_SURROGATES.key {
        return (profile < SparkProfile::V4_2).then_some(ConfigValue::Bool(true));
    }
    // Spark 3.5 has neither switch: its `encode` and `decode` take any Java charset and replace what
    // the charset cannot code (3.5.7 run; 4.0 is strict).
    if entry.key == LEGACY_JAVA_CHARSETS.key || entry.key == LEGACY_CODING_ERROR_ACTION.key {
        return (profile < SparkProfile::V4_0).then_some(ConfigValue::Bool(true));
    }
    // `spark.sql.legacy.timeParserPolicy` is `EXCEPTION` in 3.5 and `CORRECTED` from 4.0 (3.5.7, 4.0.0 and
    // 4.3.0 runs of `spark.conf.get`).
    if entry.key == LEGACY_TIME_PARSER_POLICY.key {
        return (profile < SparkProfile::V4_0).then(|| ConfigValue::String("EXCEPTION".into()));
    }
    // Up to 4.2, Parquet schema inference opens zero-byte files too.
    if entry.key == IO_PARQUET_INFER_EMPTY_FILES.key {
        return (profile < SparkProfile::V4_3).then_some(ConfigValue::Bool(true));
    }
    // Spark 4.3 rewrote the inference of VARIANT shredding schemas.
    if entry.key == IO_PARQUET_VARIANT_FIELD_STATISTICS.key {
        return (profile >= SparkProfile::V4_3).then_some(ConfigValue::Bool(true));
    }
    let off = if entry.key == ANSI_ENABLED.key || entry.key == IO_JSON_EXACT_STRINGS.key {
        // `spark.sql.json.enableExactStringParsing` came in Spark 4.0.
        profile < SparkProfile::V4_0
    } else if entry.key == PYTHON_UDTF_ARROW_ENABLED.key || entry.key == IO_JSON_SORT_KEYS.key {
        // Spark's JSON writer honours `sortKeys` from 4.2 (3.5.9, 4.0.5, 4.1.4 and 4.2.0 runs).
        profile < SparkProfile::V4_2
    } else if entry.key == IO_PARQUET_VARIANT_ANNOTATE.key
        || entry.key == IO_PARQUET_VARIANT_SHRED.key
        || entry.key == VARIANT_PUSH_INTO_SCAN.key
    {
        // `pushVariantIntoScan` is off in Spark 4.0 and on from 4.1.
        profile < SparkProfile::V4_1
    } else if entry.key == IO_TEXT_SECOND_OFFSETS.key {
        // `spark.sql.files.supportSecondOffsetFormat` (default true) came in Spark 4.0; 3.5 writes `[XXX]`.
        profile < SparkProfile::V4_0
    } else {
        (entry.key == IO_TEXT_TIME_NANOS.key || entry.key == IO_TEXT_INFER_TIME.key)
            && profile < SparkProfile::V4_3
    };
    off.then_some(ConfigValue::Bool(false))
}

/// Fails when `key` is one of the switches the engine refuses and `value` sets it to the refused value.
fn refuse_unsupported_switch(key: &str, value: &str) -> Result<(), KrishivError> {
    let refused = UNSUPPORTED_COLLATION_SWITCHES
        .iter()
        .map(|k| (*k, "true"))
        .chain(UNSUPPORTED_CHAR_VARCHAR_SWITCHES.iter().copied())
        .find(|(k, v)| k.eq_ignore_ascii_case(key) && value.trim().eq_ignore_ascii_case(v));
    if let Some((_, v)) = refused {
        return Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: format!("{key} = {v}"),
        }
        .into());
    }
    Ok(())
}

/// CHAR/VARCHAR switches the engine does not implement, with the value that leaves Spark's default
/// (design `P2-T001b-char-varchar.md`, point (b); ADR 0008: refused, not ignored). `readSideCharPadding`
/// off moves the padding to the write side, which Krishiv does not do, and `noCharPaddingInPredicate`
/// only matters with it off.
const UNSUPPORTED_CHAR_VARCHAR_SWITCHES: &[(&str, &str)] = &[
    ("spark.sql.charAsVarchar", "true"),
    ("spark.sql.preserveCharVarcharTypeInfo", "true"),
    ("spark.sql.readSideCharPadding", "false"),
    ("spark.sql.legacy.noCharPaddingInPredicate", "true"),
];

/// The builder's initial settings, checked as `SET` checks a runtime one: the
/// refused switches, and a time zone resolved against the time zone database
/// (the registry checks only its form), so an unknown or padded zone fails
/// when the session is built, as Spark's `SQLConf` check fails it.
pub(crate) fn check_pairs(pairs: &[(String, String)]) -> Result<(), KrishivError> {
    pairs.iter().try_for_each(|(k, v)| {
        refuse_unsupported_switch(k, v)?;
        check_time_zone(k, v)?;
        check_progress_interval(k, v)
    })
}

/// Whether `key` is one the Spark of `profile` does not know, so that it takes any text: 3.5 has no pipe syntax.
pub(crate) fn unknown_to(key: &str, profile: SparkProfile) -> bool {
    key == "spark.sql.operatorPipeSyntaxEnabled" && profile < SparkProfile::V4_0
}

/// `spark.sql.error.messageFormat` takes `DEBUG` since Spark 4.2; the shared check in `krishiv-common` knows no profile
/// and has 4.2's options.
pub(crate) fn check_message_format(
    key: &str,
    value: &str,
    profile: SparkProfile,
) -> Result<(), KrishivError> {
    const OPTIONS: [&str; 3] = ["PRETTY", "MINIMAL", "STANDARD"];
    if key != "spark.sql.error.messageFormat"
        || profile >= SparkProfile::V4_2
        || OPTIONS.iter().any(|o| value.eq_ignore_ascii_case(o))
    {
        return Ok(());
    }
    Err(InvalidConfValueOutOfRangeOfOptions {
        conf_value: value.to_owned(),
        conf_name: key.to_owned(),
        conf_options: OPTIONS.join(", "),
    }
    .into())
}

/// `INVALID_CONF_VALUE.REQUIREMENT` for a progress interval between zero and one second
/// (EN-B2: sampling every query that often costs more than the samples are worth).
fn check_progress_interval(key: &str, value: &str) -> Result<(), KrishivError> {
    let entry = &krishiv_common::config::EVENTS_PROGRESS_INTERVAL;
    if key != entry.key {
        return Ok(());
    }
    match entry.parse(key, value)?.as_duration() {
        Some(d) if !d.is_zero() && d < std::time::Duration::from_secs(1) => {
            Err(InvalidConfValueRequirement {
                conf_name: key.to_owned(),
                conf_value: value.to_owned(),
                conf_requirement: "The value must be 0 or at least 1s.".to_owned(),
            }
            .into())
        }
        _ => Ok(()),
    }
}

/// `INVALID_CONF_VALUE.TIME_ZONE` when `key` is a time zone setting (its
/// canonical key or the Spark alias) and `value`, as given, is no zone.
fn check_time_zone(key: &str, value: &str) -> Result<(), KrishivError> {
    if lookup(key).is_some_and(|e| e.value_type == ValueType::TimeZone)
        && resolve_zone(value).is_err()
    {
        return Err(InvalidConfValueTimeZone {
            conf_name: key.to_owned(),
            conf_value: value.to_owned(),
        }
        .into());
    }
    Ok(())
}

/// Spark switches for collation features the engine refuses (ADR 0043 Decision 7 and 9): the
/// collation-aware hash functions and collated map keys. `spark.sql.collation.schemaLevel.enabled`
/// is a registered key (owner decision 2026-11-07): schemas then store and show their default, and
/// refuse tables, views and functions until the default is applied.
const UNSUPPORTED_COLLATION_SWITCHES: &[&str] = &[
    "spark.sql.legacy.collationAwareHashFunctions",
    "spark.sql.collation.allowInMapKeys",
];

impl ConfStore {
    pub(crate) fn new(config: Config) -> Self {
        Self::with_local_zone(config, &local_zone())
    }

    /// A store starting at this one's current configuration, with the same
    /// local zone, whose `RESET` restores `baseline` (the runtime's
    /// configuration) and this one's build-time session keys. Spark's
    /// `cloneSession` gives the clone empty initial session options
    /// (`SparkSession.scala:286-298` at v4.3.0, and likewise at v3.5.0,
    /// v4.0.0, v4.1.0 and v4.2.0), so its `RESET` restores the shared
    /// state's configuration only (`ResetCommand`, `SetCommand.scala:220-238`
    /// at v4.3.0). The build-time keys (the memory limit) describe the pool
    /// the clone is built with, so they stay.
    pub(crate) fn copy_onto(&self, baseline: &Config) -> Self {
        let (config, _) = self.versioned_snapshot();
        let mut initial = baseline.clone();
        for key in SESSION_BUILD_TIME {
            initial.reset_key(key, &self.initial);
        }
        Self {
            current: RwLock::new((config, 0)),
            initial,
            local_zone: Arc::clone(&self.local_zone),
            static_catalogs: self.static_catalogs,
            start_catalog: self.start_catalog.clone(),
            profile: self.profile,
        }
    }

    fn with_local_zone(config: Config, local_zone: &str) -> Self {
        Self {
            current: RwLock::new((Arc::new(config.clone()), 0)),
            initial: config,
            local_zone: Arc::from(local_zone),
            static_catalogs: false,
            start_catalog: None,
            profile: SparkProfile::default(),
        }
    }

    /// This store for a session of `profile` (the defaults that differ by Spark release).
    pub(crate) fn with_profile(mut self, profile: SparkProfile) -> Self {
        self.profile = profile;
        self
    }

    /// The session's Spark profile.
    pub(crate) fn profile(&self) -> SparkProfile {
        self.profile
    }

    /// The zone an unset `spark.sql.session.timeZone` means.
    pub(crate) fn local_zone(&self) -> &str {
        &self.local_zone
    }

    /// The configuration one query reads, and its version: an unset session
    /// time zone is the local zone here, so plans, casts and functions
    /// never see it unset. The stored configuration keeps it unset, so `SET`
    /// does not list it (as in Spark).
    pub(crate) fn query_snapshot(&self) -> (Arc<Config>, u64) {
        let settings = self.statement_settings();
        (settings.query, settings.version)
    }

    /// The configuration as it is now, as a statement keeps it from its start to its end.
    pub(crate) fn statement_settings(&self) -> StatementSettings {
        let (set, version) = self.versioned_snapshot();
        let query = self.as_queried(Arc::clone(&set));
        StatementSettings {
            set,
            query,
            version,
        }
    }

    /// `config` with the values a query reads for the keys it leaves unset.
    fn as_queried(&self, config: Arc<Config>) -> Arc<Config> {
        let zone_unset = config.get(&SESSION_TIME_ZONE).is_none();
        let profile_keys: Vec<(&ConfigEntry, ConfigValue)> = PROFILE_KEYS
            .into_iter()
            .filter(|entry| !config.is_set(entry))
            .filter_map(|entry| Some((entry, profile_default(entry, self.profile)?)))
            .collect();
        if !zone_unset && profile_keys.is_empty() {
            return config;
        }
        let mut effective = Config::clone(&config);
        // The profile's defaults are what every reader of the query's configuration sees, not only
        // `value` (review R2-2 of PR-26c-4).
        for (entry, value) in &profile_keys {
            if effective.set(entry.key, &value.to_string()).is_err() {
                return config;
            }
        }
        if zone_unset
            && effective
                .set(SESSION_TIME_ZONE.key, &self.local_zone)
                .is_err()
        {
            // Not reached: `local_zone` only returns zones the entry accepts.
            return config;
        }
        Arc::new(effective)
    }

    pub(crate) fn snapshot(&self) -> Arc<Config> {
        self.versioned_snapshot().0
    }

    /// The configuration as a query sees it ([`Self::query_snapshot`] without its version): the
    /// reader for any key whose unset value depends on the session's Spark profile
    /// (`spark.sql.ansi.enabled` and the parser options it gates), so a parse outside a query
    /// agrees with the query and with `conf.get`. `${..}` substitution reads [`Self::snapshot`]:
    /// Spark substitutes only keys that are set, never a default.
    pub(crate) fn effective(&self) -> Arc<Config> {
        self.query_snapshot().0
    }

    /// Whether `config` gives a server-scoped store key (`krishiv_io::is_server_scoped_option`:
    /// endpoints, regions, accounts, key files) another value than the configuration the session
    /// was built with, i.e. whether the session itself redirected a store (P3-T067b).
    pub(crate) fn store_settings_changed(&self, config: &Config) -> bool {
        let endpoints = |c: &Config| {
            let mut v: Vec<(String, String)> = c
                .explicit_unregistered()
                .into_iter()
                .filter(|(k, _)| krishiv_io::is_server_scoped_option(k))
                .map(|(k, v)| (k.to_ascii_lowercase(), v.to_owned()))
                .collect();
            v.sort();
            v
        };
        endpoints(config) != endpoints(&self.initial)
    }

    /// Every explicitly set key with its value as text, sorted by key: what
    /// `SET` lists and Spark Connect's `Config` `GetAll` returns.
    pub(crate) fn explicit_entries(&self) -> Vec<(String, String)> {
        let config = self.snapshot();
        let mut rows: Vec<(String, String)> = config
            .explicit_registered_as_set()
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .chain(
                config
                    .explicit_unregistered()
                    .into_iter()
                    .map(|(key, value)| (key.to_owned(), value.to_owned())),
            )
            .collect();
        rows.sort_unstable();
        rows
    }

    /// The configuration and its version, read together.
    pub(crate) fn versioned_snapshot(&self) -> (Arc<Config>, u64) {
        let current = self.current.read().unwrap_or_else(PoisonError::into_inner);
        (Arc::clone(&current.0), current.1)
    }

    pub(crate) fn update(
        &self,
        f: impl FnOnce(&mut Config) -> Result<(), KrishivError>,
    ) -> Result<(), KrishivError> {
        let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
        let mut next = Config::clone(&current.0);
        f(&mut next)?;
        *current = (Arc::new(next), current.1.wrapping_add(1));
        Ok(())
    }

    /// The value of `key` as `spark.conf.get` and `SET key` show it: an
    /// unset session time zone shows the local zone.
    pub(crate) fn value(&self, key: &str) -> Option<String> {
        let config = self.snapshot();
        if let Some(entry) = lookup(krishiv_common::config::resolve_alternative(key))
            && !config.is_set(entry)
            && let Some(v) = profile_default(entry, self.profile)
        {
            return Some(v.to_string());
        }
        get(&config, key).or_else(|| {
            lookup(key)
                .is_some_and(|entry| entry.key == SESSION_TIME_ZONE.key)
                .then(|| self.local_zone.to_string())
        })
    }

    /// Restores the configuration the session was built with, bumping the
    /// version so running analyses are redone (`RESET` with no key).
    pub(crate) fn reset(&self) {
        let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
        *current = (Arc::new(self.initial.clone()), current.1.wrapping_add(1));
    }

    /// Restores `key` to the value the session was built with: the
    /// builder's value, or the default when neither sets it (`RESET key`).
    pub(crate) fn reset_key(&self, key: &str) {
        let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
        let mut next = Config::clone(&current.0);
        next.reset_key(key, &self.initial);
        *current = (Arc::new(next), current.1.wrapping_add(1));
    }
}

/// The zone Java's `TimeZone.getDefault` gives on this host, which is the
/// default of `spark.sql.session.timeZone`.
pub(crate) fn local_zone() -> String {
    let tz = zone_env(cfg!(windows), std::env::var("TZ").ok());
    let link = std::fs::read_link("/etc/localtime").ok();
    let file = std::fs::read_to_string("/etc/timezone").ok();
    let system = system_zone();
    local_zone_from(
        tz.as_deref(),
        link.as_deref().and_then(std::path::Path::to_str),
        file.as_deref(),
        system.as_deref(),
    )
}

/// The `TZ` that decides the zone: none on Windows, where the JDK reads the
/// zone Windows is set to (`GetDynamicTimeZoneInformation` mapped through
/// `tzmappings`, `TimeZone_md.c`) and never `TZ`. From the JDK source, not a
/// Spark run on Windows; the Windows wheel job sets a `TZ` that differs from
/// the system zone and checks the system zone wins.
fn zone_env(windows: bool, tz: Option<String>) -> Option<String> {
    tz.filter(|_| !windows)
}

/// The IANA name of the zone Windows is set to (Windows has no
/// `/etc/localtime`). Java maps the Windows zone through its own
/// `tzmappings`, so for the same zone and region the name can differ from
/// Java's (a legacy alias such as `Asia/Calcutta`, or another city of the
/// same zone); [`java_zone_id`] keeps or drops the name as it is.
#[cfg(windows)]
fn system_zone() -> Option<String> {
    iana_time_zone::get_timezone().ok()
}

/// Unix hosts name their zone through `/etc/localtime` or `/etc/timezone`.
#[cfg(not(windows))]
fn system_zone() -> Option<String> {
    None
}

/// [`local_zone`] with its inputs as arguments. Checked against Spark 4.2.0
/// runs: a non-empty `TZ` decides alone (without a leading `:` or `posix/`)
/// and is `GMT` when Java does not know it; else the zone `/etc/localtime`
/// links to (without `posix/`). Java compares a non-link `/etc/localtime` with the zoneinfo
/// files; this reads `/etc/timezone` instead, else `UTC`. Java asks libc for
/// the offset of a `TZ` it does not know, which reads POSIX strings
/// ([`posix_zone_id`]). `system` is the platform's own zone name where it has
/// no such files (Windows), read last.
fn local_zone_from(
    tz: Option<&str>,
    link: Option<&str>,
    file: Option<&str>,
    system: Option<&str>,
) -> String {
    if let Some(tz) = tz.filter(|tz| !tz.is_empty()) {
        let name = tz.strip_prefix(':').unwrap_or(tz);
        let name = name.strip_prefix("posix/").unwrap_or(name);
        return java_zone_id(name)
            .or_else(|| posix_zone_id(name))
            .unwrap_or_else(|| "GMT".to_owned());
    }
    link.and_then(|link| link.rsplit_once("zoneinfo/"))
        .map(|(_, zone)| zone.strip_prefix("posix/").unwrap_or(zone))
        .or_else(|| file.map(str::trim))
        .or(system)
        .and_then(java_zone_id)
        .unwrap_or_else(|| "UTC".to_owned())
}

/// The id Java's `TimeZone` gives `name`, when it knows it: a region or
/// short id of the database as written (case matters), or `GMT` with an
/// offset. Java reads no other offset spelling, unlike
/// `spark.sql.session.timeZone`.
fn java_zone_id(name: &str) -> Option<String> {
    let accepted = SESSION_TIME_ZONE.parse(SESSION_TIME_ZONE.key, name).is_ok();
    if !accepted || resolve_zone(name).is_err() {
        return None;
    }
    let is_offset =
        name == "Z" || (FixedOffset::parse(name).is_some() && name.contains(['+', '-']));
    if !is_offset {
        return Some(name.to_owned());
    }
    name.starts_with("GMT").then(|| zone_id(name))
}

/// The id Java gives a POSIX `TZ` string it does not know as a name: `GMT` with
/// the offset of the string's head, whose sign POSIX writes the other way
/// round (`UTC+5` is `GMT-05:00`, `CET-1CEST,M3.5.0,M10.5.0/3` is `GMT+01:00`).
/// Java reads the offset in force now and this one the standard offset, so
/// they differ during daylight saving.
fn posix_zone_id(tz: &str) -> Option<String> {
    let rest = match tz.strip_prefix('<') {
        Some(quoted) => quoted.split_once('>')?.1,
        None => {
            let letters = tz.bytes().take_while(u8::is_ascii_alphabetic).count();
            if letters < 3 {
                return None;
            }
            &tz[letters..]
        }
    };
    let (behind, rest) = match rest.strip_prefix('-') {
        Some(rest) => (false, rest),
        None => (true, rest.strip_prefix('+').unwrap_or(rest)),
    };
    let (hours, rest) = leading_number(rest)?;
    let minutes = match rest.strip_prefix(':') {
        Some(rest) => leading_number(rest)?.0,
        None => 0,
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    if hours == 0 && minutes == 0 {
        return Some("GMT".to_owned());
    }
    let sign = if behind { '-' } else { '+' };
    Some(format!("GMT{sign}{hours:02}:{minutes:02}"))
}

/// The number `text` starts with, and what follows it.
fn leading_number(text: &str) -> Option<(u32, &str)> {
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    Some((text[..digits].parse().ok()?, &text[digits..]))
}

/// The value of `key` in `config` as text: a registered entry (by its
/// `krishiv.*` key or Spark alias) with its default, else an unregistered
/// key as set.
pub(crate) fn get(config: &Config, key: &str) -> Option<String> {
    match lookup(krishiv_common::config::resolve_alternative(key)) {
        Some(entry) => config.text(entry),
        None => config.get_unregistered(key).map(str::to_owned),
    }
}

/// The text `key` was set to in `config`, or `None` when it is not set: a registered entry's
/// default is not a set value (Spark's `SQLConf.getConfString(key, "")`, which `${key}` reads).
pub(crate) fn get_set(config: &Config, key: &str) -> Option<String> {
    match lookup(krishiv_common::config::resolve_alternative(key)) {
        Some(entry) if config.is_set(entry) => config.text(entry),
        Some(_) => None,
        None => config.get_unregistered(key).map(str::to_owned),
    }
}

/// What `${key}` reads in a session of `profile`: Spark's `SQLConf.getConfString(key, "")` (v4.3.0
/// `SQLConf.scala:9842-9857`). A set key gives its text; an unset fallback entry reads its parent (a core parent
/// unset gives the empty text, since `SQLConf` registers no entry for it); an unset entry of the profile's Spark
/// release runs its converter on the empty text, so a typed one is Spark's `INVALID_CONF_VALUE` (naming the last
/// key of the chain) and any other key gives the empty text.
pub(crate) fn substitution_text(
    config: &Config,
    key: &str,
    profile: SparkProfile,
) -> Result<String, KrishivError> {
    use krishiv_common::config::{
        MAX_FALLBACK_HOPS, SparkDefault, spark_default, spark_empty_text,
    };
    let line = profile.line();
    let mut key = key;
    for _ in 0..=MAX_FALLBACK_HOPS {
        if let Some(text) = get_set(config, key) {
            return Ok(text);
        }
        match spark_default(line, key).map(|e| e.default) {
            Some(SparkDefault::Fallback(parent)) => key = parent,
            Some(SparkDefault::CoreFallback(core, ..)) => {
                return Ok(get_set(config, core).unwrap_or_default());
            }
            _ => {
                return spark_empty_text(line, key)
                    .map_or(Ok(String::new()), |r| Err(r.error(key)));
            }
        }
    }
    // A cycle no release has: read as the key Spark does not know.
    Ok(String::new())
}

/// The default of the registered entry `key` names (by its `krishiv.*` key or Spark alias), as text.
pub(crate) fn registered_default(key: &str) -> Option<String> {
    lookup(krishiv_common::config::resolve_alternative(key))
        .and_then(|entry| entry.default.as_ref())
        .map(ToString::to_string)
}

/// Whether `key` can change after the session is built, in a session of `profile`. A key Krishiv does not
/// register can, unless the profile's Spark release registers it as a static SQL entry (`spark.sql.warehouse.dir`) or as an
/// entry that is not a SQL one (`spark.executor.memory`): Spark refuses to change both at runtime
/// (v4.3.0 `RuntimeConfig.requireNonStaticConf`). Set them when the session is built ([`crate::SessionBuilder::config`]).
/// A change to a core key is still accepted in the cases Spark accepts one ([`RuntimeConf::core_change_allowed`]),
/// while `isModifiable` answers false for it, as Spark's does.
pub(crate) fn is_modifiable(key: &str, profile: SparkProfile) -> bool {
    match lookup(key) {
        Some(entry) => entry.scope == Scope::Session && !SESSION_BUILD_TIME.contains(&entry.key),
        None => {
            !krishiv_common::config::spark_default(profile.line(), key).is_some_and(|e| e.is_static)
                && !krishiv_common::config::is_spark_core_key(key)
                && !crate::secrets::is_secrets_key(key)
        }
    }
}

/// The refusal of a runtime change to `key`, which [`RuntimeConf::is_modifiable`] answers false for: Spark's
/// `CANNOT_MODIFY_CONFIG` for a core Spark key, else `CANNOT_MODIFY_STATIC_CONFIG`.
fn cannot_modify(key: &str) -> KrishivError {
    let quoted = format!("\"{key}\"");
    if krishiv_common::config::is_spark_core_key(key) {
        CannotModifyConfig {
            key: quoted,
            docroot: SPARK_DOC_ROOT.to_owned(),
        }
        .into()
    } else {
        CannotModifyStaticConfig { key: quoted }.into()
    }
}

/// What Spark's `spark.conf.get(key)` answers for a key ([`RuntimeConf::get_as_spark`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SparkConfValue {
    /// A value: set, or a default.
    Value(String),
    /// No value and no error: an optional Spark entry that is unset.
    NoValue,
    /// `SQL_CONF_NOT_FOUND`: no entry registers the key and it is unset.
    NotFound,
    /// An entry that falls back to a core key, and the value set for that key does not convert to the entry's
    /// type: `INVALID_CONF_VALUE.TYPE_MISMATCH` ([`SparkConfValue::into_error`]).
    Invalid {
        /// The core key that holds the value.
        conf_name: String,
        /// The value, as set.
        conf_value: String,
        /// The type Spark names: `int`, `boolean`, `time in SECONDS` or `bytes in BYTE`.
        conf_type: &'static str,
        /// Set when the value converts but the core entry's check refuses it
        /// (`INVALID_CONF_VALUE.REQUIREMENT`): the message, and `conf_value` is the converted text.
        requirement: Option<&'static str>,
    },
}

impl SparkConfValue {
    /// Spark's error for [`SparkConfValue::Invalid`]; `None` for the other answers.
    #[must_use]
    pub fn into_error(self) -> Option<KrishivError> {
        match self {
            Self::Invalid {
                conf_name,
                conf_value,
                conf_type: _,
                requirement: Some(conf_requirement),
            } => Some(
                InvalidConfValueRequirement {
                    conf_value,
                    conf_name,
                    conf_requirement: conf_requirement.to_owned(),
                }
                .into(),
            ),
            Self::Invalid {
                conf_name,
                conf_value,
                conf_type,
                requirement: None,
            } => Some(
                InvalidConfValueTypeMismatch {
                    // The error repeats the value: hide a credential-like one as `set` does.
                    conf_value: if is_redacted_setting(&conf_name, Some(&conf_value)) {
                        REDACTED.to_owned()
                    } else {
                        conf_value
                    },
                    conf_name,
                    conf_type: conf_type.to_owned(),
                }
                .into(),
            ),
            _ => None,
        }
    }
}

/// Why a core key's text is refused: it does not convert (the type name Spark reports), or it converts and the
/// entry's check refuses it (the converted text and Spark's message).
enum CoreError {
    Type(&'static str),
    Requirement(String, &'static str),
}

/// The check of a core entry (`checkValue`): `(core key, smallest accepted value, message)`.
const CORE_CHECKS: &[(&str, i128, &str)] = &[
    (
        "spark.python.worker.idleTimeoutSeconds",
        0,
        "The idle timeout should be 0 or positive.",
    ),
    (
        "spark.python.worker.tracebackDumpIntervalSeconds",
        0,
        "The interval should be 0 or positive.",
    ),
    (
        "spark.shuffle.spill.maxSizeInBytesForSpillThreshold",
        1,
        "The threshold should be positive.",
    ),
    (
        "spark.buffer.size",
        0,
        "The buffer size must not be negative",
    ),
];

/// The text of a core key's value read through the converter of the entry that falls back to it
/// (`ConfigEntry.stringConverter` of the entry's `valueConverter`, then its check), or why Spark refuses it.
fn convert_core(core: &str, raw: &str, ty: CoreType) -> Result<String, CoreError> {
    let (number, text) = match ty {
        CoreType::Text => return Ok(raw.to_owned()),
        CoreType::Bool => {
            return match raw.trim().to_ascii_lowercase().as_str() {
                "true" => Ok("true".to_owned()),
                "false" => Ok("false".to_owned()),
                _ => Err(CoreError::Type("boolean")),
            };
        }
        CoreType::Int => {
            let n = raw
                .trim()
                .parse::<i32>()
                .map_err(|_| CoreError::Type("int"))?;
            (i128::from(n), n.to_string())
        }
        CoreType::TimeSeconds => {
            // `JavaUtils.timeStringAs(str, SECONDS)`, truncating, then printed in milliseconds
            // (`TimeUnit.convert` saturates at the 64-bit limits).
            let mismatch = || CoreError::Type("time in SECONDS");
            let (n, unit) = split_unit(raw).ok_or_else(mismatch)?;
            let seconds = match unit.as_str() {
                "us" => n / 1_000_000,
                "ms" => n / 1000,
                "" | "s" => n,
                "m" | "min" => n.saturating_mul(60),
                "h" => n.saturating_mul(3600),
                "d" => n.saturating_mul(86_400),
                _ => return Err(mismatch()),
            };
            let seconds = seconds.clamp(i128::from(i64::MIN), i128::from(i64::MAX));
            let ms = seconds
                .saturating_mul(1000)
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX));
            (ms, format!("{ms}ms"))
        }
        CoreType::Bytes => {
            // `JavaUtils.byteStringAs`: a bare number is bytes; `k`, `m`, `g`, `t`, `p` take an optional `b`.
            let mismatch = || CoreError::Type("bytes in BYTE");
            let (n, unit) = split_unit(raw).ok_or_else(mismatch)?;
            let shift: u32 = match unit.as_str() {
                "" | "b" => 0,
                "k" | "kb" => 10,
                "m" | "mb" => 20,
                "g" | "gb" => 30,
                "t" | "tb" => 40,
                "p" | "pb" => 50,
                _ => return Err(mismatch()),
            };
            let bytes = n.checked_mul(1_i128 << shift).ok_or_else(mismatch)?;
            if bytes > i128::from(i64::MAX) || bytes < i128::from(i64::MIN) {
                return Err(mismatch());
            }
            (bytes, format!("{bytes}b"))
        }
    };
    match CORE_CHECKS.iter().find(|(k, ..)| *k == core) {
        Some((_, least, message)) if number < *least => Err(CoreError::Requirement(text, message)),
        _ => Ok(text),
    }
}

/// `<number><unit>` of a Spark time or size string (the unit lower-cased, possibly empty; the number may be
/// negative and must fit 64 bits).
fn split_unit(raw: &str) -> Option<(i128, String)> {
    let t = raw.trim().to_ascii_lowercase();
    let digits = t.strip_prefix('-').unwrap_or(&t);
    let end = digits
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(digits.len());
    if end == 0 {
        return None;
    }
    let sign = t.len() - digits.len();
    let n = t[..sign + end].parse::<i64>().ok()?;
    Some((i128::from(n), t[sign + end..].to_owned()))
}

/// The runtime configuration of a session (Spark's `spark.conf`). Changes
/// apply to queries that start afterwards.
///
/// ```
/// let session = krishiv_session::Session::new()?;
/// session.conf().set("spark.sql.caseSensitive", "true")?;
/// assert_eq!(session.conf().get("spark.sql.caseSensitive").as_deref(), Some("true"));
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
#[derive(Debug, Clone)]
pub struct RuntimeConf {
    store: Arc<ConfStore>,
    /// `Some` for the configuration of a read-only session (ON-E1): `set` and `unset` are refused,
    /// and the refusal is audited against the session while it lives.
    read_only: Option<(
        std::sync::Weak<crate::session::SessionState>,
        crate::session::SessionMode,
    )>,
    /// `Some` for the configuration of an app session (DP-E2): the settings that let a write change
    /// a table's schema are refused.
    app: Option<std::sync::Weak<crate::session::SessionState>>,
}

impl RuntimeConf {
    pub(crate) fn new(store: Arc<ConfStore>) -> Self {
        Self {
            store,
            read_only: None,
            app: None,
        }
    }

    /// The configuration of `session`: read-only when the session is (ON-E1).
    pub(crate) fn of(session: &Arc<crate::session::SessionState>) -> Self {
        Self {
            store: Arc::clone(&session.conf),
            read_only: session
                .mode
                .restricted()
                .then(|| (Arc::downgrade(session), session.mode)),
            app: (session.principal.acting_app.is_some()).then(|| Arc::downgrade(session)),
        }
    }

    /// DP-E2: `KRISHIV_SESSION_MODE_NOT_ALLOWED` (mode `app`) for a setting an app session may not
    /// turn on; `Ok` for any other setting or session.
    fn refuse_app(&self, key: &str, value: &str) -> Result<(), KrishivError> {
        const WHAT: &str = "turning on automatic schema changes";
        let Some(state) = &self.app else {
            return Ok(());
        };
        if !krishiv_sql::is_app_refused_setting(key, value) {
            return Ok(());
        }
        match state.upgrade() {
            Some(state) => {
                crate::access::refuse_app_in(&state, krishiv_sql::StatementClass::Session, WHAT)
            }
            None => Err(krishiv_common::error::KrishivSessionModeNotAllowed {
                mode: "app".to_owned(),
                what: WHAT.to_owned(),
            }
            .into()),
        }
    }

    /// ON-E1: `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` (`SESSION`) for a change of a read-only session's
    /// configuration, as `SET` gives it; `Ok` for any other session.
    fn refuse_read_only(&self) -> Result<(), KrishivError> {
        let Some((state, mode)) = &self.read_only else {
            return Ok(());
        };
        let class = krishiv_sql::StatementClass::Session;
        // A no-paths session refuses with its own class and names its mode, as every other refusal
        // of it does; the mode is kept here, so the class holds after the session has ended.
        let e: KrishivError = match mode {
            mode if mode.no_paths() => crate::access::mode_not_allowed(
                *mode,
                format!("a statement of class {}", class.name()),
            ),
            _ => krishiv_common::error::KrishivMcpStatementNotAllowed {
                statement_class: class.name().to_owned(),
            }
            .into(),
        };
        Err(match state.upgrade() {
            Some(state) => crate::access::audit_read_only(&state, class, e),
            None => e,
        })
    }

    /// Whether the read-only session this handle came from is still alive (tests: a refusal after it
    /// ended writes no audit record).
    #[cfg(test)]
    pub(crate) fn read_only_session_alive(&self) -> bool {
        self.read_only
            .as_ref()
            .is_some_and(|(w, _)| w.strong_count() > 0)
    }

    /// The value of `key`: a set value or a registered entry's default;
    /// `None` for an unset key without a default.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// assert_eq!(session.conf().get("spark.sql.ansi.enabled").as_deref(), Some("true"));
    /// assert_eq!(session.conf().get("my.app.flag"), None);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn get(&self, key: &str) -> Option<String> {
        self.store.value(key)
    }

    /// What Spark's `spark.conf.get(key)` answers (acceptance SV-3): [`Self::get`]'s value, else for a key
    /// Krishiv does not register but Spark does
    /// ([`krishiv_common::config::spark_default`]), Spark's default: a value, no value for an optional
    /// entry, or what the entry it falls back to answers. [`SparkConfValue::NotFound`] for a key neither
    /// registers (and, as before, for a Krishiv entry without a default that is unset).
    ///
    /// ```
    /// use krishiv_session::SparkConfValue;
    /// # let session = krishiv_session::Session::new()?;
    /// let conf = session.conf();
    /// let v = conf.get_as_spark("spark.sql.execution.arrow.pyspark.enabled");
    /// assert_eq!(v, SparkConfValue::Value("true".to_owned()));
    /// assert_eq!(conf.get_as_spark("my.app.flag"), SparkConfValue::NotFound);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn get_as_spark(&self, key: &str) -> SparkConfValue {
        use krishiv_common::config::SparkDefault;
        let mut at = key;
        // A fallback chain is a few entries long (the table's test checks each ends); the bound only stops a
        // cycle a later release could add.
        for hop in 0..krishiv_common::config::MAX_FALLBACK_HOPS {
            if let Some(v) = self.get(at) {
                return SparkConfValue::Value(v);
            }
            // A Spark key Krishiv takes as the alias of an entry with no default and no value
            // (`spark.sql.shuffle.partitions`, a hint) answers Spark's default, as Spark does.
            let entry = self
                .spark_entry(at)
                .or_else(|| krishiv_common::config::spark_default(self.store.profile.line(), at));
            let Some(entry) = entry else {
                return if hop == 0 {
                    SparkConfValue::NotFound
                } else {
                    SparkConfValue::NoValue
                };
            };
            match entry.default {
                SparkDefault::Value(v) => return SparkConfValue::Value(v.to_owned()),
                SparkDefault::NoValue => return SparkConfValue::NoValue,
                SparkDefault::Fallback(next) => at = next,
                SparkDefault::CoreFallback(core, unset, ty) => {
                    return match self.get(core) {
                        Some(raw) => match convert_core(core, &raw, ty) {
                            Ok(v) => SparkConfValue::Value(v),
                            Err(CoreError::Type(conf_type)) => SparkConfValue::Invalid {
                                conf_name: core.to_owned(),
                                conf_value: raw,
                                conf_type,
                                requirement: None,
                            },
                            Err(CoreError::Requirement(converted, message)) => {
                                SparkConfValue::Invalid {
                                    conf_name: core.to_owned(),
                                    conf_value: converted,
                                    conf_type: "",
                                    requirement: Some(message),
                                }
                            }
                        },
                        None => unset.map_or(SparkConfValue::NoValue, |v| {
                            SparkConfValue::Value(v.to_owned())
                        }),
                    };
                }
            }
        }
        SparkConfValue::NoValue
    }

    /// The entry the session profile's Spark release registers under `key`, when Krishiv does not register
    /// the key itself ([`krishiv_common::config::spark_default`] of the profile's release line).
    ///
    /// ```
    /// use krishiv_common::config::SparkDefault;
    /// use krishiv_plan::analyzer::SparkProfile;
    /// let key = "spark.sql.execution.arrow.enabled";
    /// let s = krishiv_session::Session::builder().profile(SparkProfile::V4_1).build()?;
    /// assert_eq!(s.conf().spark_entry(key).map(|e| e.default), Some(SparkDefault::Value("false")));
    /// assert_eq!(s.conf().spark_entry("krishiv.exec.batchSize"), None);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn spark_entry(&self, key: &str) -> Option<krishiv_common::config::SparkEntry> {
        if lookup(krishiv_common::config::resolve_alternative(key)).is_some() {
            return None;
        }
        krishiv_common::config::spark_default(self.store.profile.line(), key)
    }

    /// Sets `key` to `value` for queries that start afterwards.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.conf().set("krishiv.exec.batchSize", "1024")?;
    /// let e = session.conf().set("krishiv.exec.batchSize", "many").unwrap_err();
    /// assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `CANNOT_MODIFY_STATIC_CONFIG` for an entry fixed when the session
    /// was built ([`Self::is_modifiable`]), a static Spark SQL key among them; `CANNOT_MODIFY_CONFIG` for a
    /// Spark key that is not a SQL one (`spark.executor.memory`); `KRISHIV_UNKNOWN_CONFIG` for an
    /// unknown `krishiv.*` key; `KRISHIV_INVALID_CONFIG_VALUE` for a value
    /// of the wrong type. Unknown keys of other prefixes are kept.
    /// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` for any key of a read-only session (ON-E1).
    /// `INVALID_CONF_VALUE.TIME_ZONE` for a session time zone (`spark.sql.session.timeZone`
    /// or `krishiv.sql.session.timeZone`) no zone database entry or offset names.
    ///
    /// When the pair is one `Config.get` hides
    /// ([`krishiv_common::redact::is_redacted_setting`]: a secret-like key, or a value that looks
    /// like a credential), the error shows `*********(redacted)` wherever it would repeat the value.
    /// Spark repeats it; this is a difference toward safety (threat model T-C8), and every other
    /// pair keeps Spark's text. Settings given at startup (`SessionBuilder::config`, the CLI's
    /// `--conf`) are the operator's own input and are not covered: their errors repeat the value.
    pub fn set(&self, key: &str, value: &str) -> Result<(), KrishivError> {
        self.refuse_read_only()?;
        self.refuse_app(key, value)?;
        self.set_unredacted(key, value).map_err(|e| {
            if is_redacted_setting(key, Some(value)) {
                e.with_value_redacted(value, key)
            } else {
                e
            }
        })
    }

    /// Whether a runtime change to the core Spark key `key` is accepted, as Spark's `requireNonStaticConf`
    /// (v4.3.0 `RuntimeConfig.scala:106-115`) accepts one: `spark.default.parallelism` always (SPARK-48773), any
    /// other while the session's `spark.sql.legacy.setCommandRejectsSparkCoreConfs` is false (its default is true).
    fn core_change_allowed(&self, key: &str) -> bool {
        const REJECTS: &str = "spark.sql.legacy.setCommandRejectsSparkCoreConfs";
        lookup(key).is_none()
            && krishiv_common::config::is_spark_core_key(key)
            && (key == "spark.default.parallelism"
                || matches!(self.get_as_spark(REJECTS), SparkConfValue::Value(v) if v.trim().eq_ignore_ascii_case("false")))
    }

    fn set_unredacted(&self, key: &str, value: &str) -> Result<(), KrishivError> {
        if !self.is_modifiable(key) && !self.core_change_allowed(key) {
            return Err(cannot_modify(key));
        }
        // Collation switches the engine does not honour yet (ADR 0043): turning one on would
        // change results silently, so it is refused.
        refuse_unsupported_switch(key, value)?;
        // A time zone setting is resolved against the time zone database,
        // which `krishiv-common` has not: the text as given, as Spark's
        // `ZoneId.of` takes it.
        check_time_zone(key, value)?;
        check_message_format(key, value, self.store.profile)?;
        if key == DEFAULT_CATALOG
            && let Some(catalogs) = &self.store.start_catalog
        {
            catalogs.check(value)?;
        }
        if lookup(key).is_some_and(|e| std::ptr::eq(e, &krishiv_common::config::SQL_DEFAULT_PATH))
            && krishiv_common::sql_path::parse_conf(value).is_none()
        {
            return Err(InvalidConfValueRequirement {
                conf_name: key.to_owned(),
                conf_value: value.to_owned(),
                conf_requirement: "The value must be empty or a comma-separated SET PATH \
                    element list (same grammar as SET PATH, except PATH is not allowed)."
                    .to_owned(),
            }
            .into());
        }
        if unknown_to(key, self.store.profile) {
            return self.store.update(|c| {
                c.set_unchecked_text(key, value);
                Ok(())
            });
        }
        self.store.update(|c| c.set(key, value).map(drop))
    }

    /// Resets `key` to the value the session was built with: the
    /// builder's value, or the default when neither sets it.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.conf().set("krishiv.exec.batchSize", "1024")?;
    /// session.conf().unset("krishiv.exec.batchSize")?;
    /// assert_eq!(session.conf().get("krishiv.exec.batchSize").as_deref(), Some("4096"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `CANNOT_MODIFY_STATIC_CONFIG` or `CANNOT_MODIFY_CONFIG` as for [`Self::set`];
    /// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` for any key of a read-only session (ON-E1).
    pub fn unset(&self, key: &str) -> Result<(), KrishivError> {
        self.refuse_read_only()?;
        if !self.is_modifiable(key) && !self.core_change_allowed(key) {
            return Err(cannot_modify(key));
        }
        self.store.reset_key(key);
        Ok(())
    }

    /// Every explicitly set key and its value as text, sorted by key, as
    /// `SET` lists them (Spark's `RuntimeConfig.getAll`). Registered keys
    /// appear under their canonical name; defaults are not listed.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.conf().set("my.app.flag", "on")?;
    /// assert!(session.conf().entries().contains(&("my.app.flag".to_owned(), "on".to_owned())));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn entries(&self) -> Vec<(String, String)> {
        self.store.explicit_entries()
    }

    /// Whether `key` can be set at runtime.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// assert!(session.conf().is_modifiable("spark.sql.ansi.enabled"));
    /// assert!(!session.conf().is_modifiable("krishiv.memory.limit"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// In a session of a server runtime the catalog declaration keys
    /// (`krishiv.catalog.<name>.*`, `spark.sql.catalog.*`) are startup only, for every role
    /// (design P3-T067 §2.2: a session-declared catalog is a client-chosen URL the server
    /// fetches); an embedded session is unchanged.
    #[must_use]
    pub fn is_modifiable(&self, key: &str) -> bool {
        is_modifiable(key, self.store.profile)
            && !(self.store.static_catalogs && crate::catalog_decl::is_declaration_key(key))
    }
}

/// The value `SET` and `SET key` print for a pair: Spark's `SQLConf.redactOptions` hides it when
/// the key or the value looks like a secret or names a URL
/// ([`is_redacted_option`]). Only the echo of `SET key = value` shows such a value.
pub(crate) fn shown(key: &str, value: String) -> String {
    if is_redacted_option(key, &value) {
        REDACTED.to_owned()
    } else {
        value
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_common::config::Config;

    use super::{ConfStore, get, local_zone_from, zone_env};
    use krishiv_common::config::{
        ANSI_ENABLED, IO_JSON_EXACT_STRINGS, IO_JSON_SORT_KEYS, IO_JSON_SURROGATES,
        PYTHON_UDTF_ARROW_ENABLED,
    };
    use krishiv_plan::analyzer::SparkProfile;

    /// What a query's configuration holds for a key whose Spark default differs by release is the profile's
    /// default, as `conf.get` shows it; a set value wins and `SET` still lists only set keys (review R2-2).
    #[test]
    fn a_query_snapshot_holds_the_profile_default() {
        let key = &PYTHON_UDTF_ARROW_ENABLED;
        for (profile, want) in [(SparkProfile::V4_1, "false"), (SparkProfile::V4_2, "true")] {
            let store = ConfStore::new(Config::default()).with_profile(profile);
            let (config, _) = store.query_snapshot();
            assert_eq!(
                config.get(key).map(ToString::to_string).as_deref(),
                Some(want)
            );
            assert_eq!(store.value(key.key).as_deref(), Some(want));
            assert!(store.explicit_entries().iter().all(|(k, _)| k != key.key));
            store.update(|c| c.set(key.key, "true").map(drop)).unwrap();
            let (config, _) = store.query_snapshot();
            assert_eq!(
                config.get(key).map(ToString::to_string).as_deref(),
                Some("true")
            );
        }
    }

    /// `spark.sql.ansi.enabled` defaults to `false` on the 3.5 profile and `true` from 4.0 (`SQLConf.scala` at
    /// v3.5.10 and v4.0.0, issue S4M-3); a set value wins on either.
    #[test]
    fn the_ansi_default_follows_the_profile() {
        let key = &ANSI_ENABLED;
        for (profile, want) in [
            (SparkProfile::V3_5, "false"),
            (SparkProfile::V4_0, "true"),
            (SparkProfile::V4_3, "true"),
        ] {
            let store = ConfStore::new(Config::default()).with_profile(profile);
            let (config, _) = store.query_snapshot();
            assert_eq!(
                config.get(key).map(ToString::to_string).as_deref(),
                Some(want),
                "{profile:?}"
            );
            assert_eq!(store.value("spark.sql.ansi.enabled").as_deref(), Some(want));
            assert!(store.explicit_entries().iter().all(|(k, _)| k != key.key));
            let flipped = if want == "true" { "false" } else { "true" };
            store.update(|c| c.set(key.key, flipped).map(drop)).unwrap();
            let (config, _) = store.query_snapshot();
            assert_eq!(
                config.get(key).map(ToString::to_string).as_deref(),
                Some(flipped)
            );
            assert_eq!(
                store.value("spark.sql.ansi.enabled").as_deref(),
                Some(flipped)
            );
        }
    }

    /// A `TIME` read from a CSV or JSON file keeps nanoseconds, and inference gives `TIME`, under the 4.3 profile
    /// only: Spark 4.2 reads every `TIME` as microseconds and infers `TIMESTAMP` (`krishiv-session/tests/time_file_scan.rs`).
    #[test]
    fn text_time_nanos_follows_the_profile() {
        for key in [
            &krishiv_common::config::IO_TEXT_TIME_NANOS,
            &krishiv_common::config::IO_TEXT_INFER_TIME,
        ] {
            for (profile, want) in [
                (SparkProfile::V4_1, "false"),
                (SparkProfile::V4_2, "false"),
                (SparkProfile::V4_3, "true"),
            ] {
                let store = ConfStore::new(Config::default()).with_profile(profile);
                let (config, _) = store.query_snapshot();
                assert_eq!(
                    config.get(key).map(ToString::to_string).as_deref(),
                    Some(want),
                    "{profile:?}"
                );
            }
        }
    }

    /// JSON reads take encoded surrogates up to 4.1, and Jackson's text of a value in a string
    /// column under 3.5 (`spark.sql.json.enableExactStringParsing`, new in Spark 4.0).
    #[test]
    fn json_strings_follow_the_profile() {
        for (profile, exact, surrogates) in [
            (SparkProfile::V3_5, "false", "true"),
            (SparkProfile::V4_0, "true", "true"),
            (SparkProfile::V4_1, "true", "true"),
            (SparkProfile::V4_2, "true", "false"),
            (SparkProfile::V4_3, "true", "false"),
        ] {
            let store = ConfStore::new(Config::default()).with_profile(profile);
            let (config, _) = store.query_snapshot();
            let got = |entry| config.get(entry).map(ToString::to_string);
            assert_eq!(
                got(&IO_JSON_EXACT_STRINGS).as_deref(),
                Some(exact),
                "{profile:?}"
            );
            assert_eq!(
                got(&IO_JSON_SURROGATES).as_deref(),
                Some(surrogates),
                "{profile:?}"
            );
            let sorts = matches!(profile, SparkProfile::V4_2 | SparkProfile::V4_3);
            assert_eq!(
                got(&IO_JSON_SORT_KEYS),
                Some(sorts.to_string()),
                "{profile:?}"
            );
        }
    }

    /// CSV and JSON writes keep an offset's seconds from the 4.0 profile on
    /// (`spark.sql.files.supportSecondOffsetFormat`, new in Spark 4.0).
    #[test]
    fn text_second_offsets_follow_the_profile() {
        for (profile, want) in [
            (SparkProfile::V3_5, "false"),
            (SparkProfile::V4_0, "true"),
            (SparkProfile::V4_3, "true"),
        ] {
            let store = ConfStore::new(Config::default()).with_profile(profile);
            let (config, _) = store.query_snapshot();
            assert_eq!(
                config
                    .get(&krishiv_common::config::IO_TEXT_SECOND_OFFSETS)
                    .map(ToString::to_string)
                    .as_deref(),
                Some(want),
                "{profile:?}"
            );
        }
    }

    #[test]
    fn a_snapshot_pairs_a_configuration_with_its_own_version() {
        // Each change sets `test.n` to the version it creates, so a snapshot
        // whose value and version differ read them across a change.
        let store = Arc::new(ConfStore::new(Config::default()));
        let writer = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                for n in 1..=2_000_u64 {
                    store
                        .update(|c| c.set("test.n", &n.to_string()).map(drop))
                        .unwrap();
                }
            })
        };
        while !writer.is_finished() {
            let (config, version) = store.versioned_snapshot();
            let value = get(&config, "test.n").map_or(0, |v| v.parse().unwrap());
            assert_eq!(value, version);
        }
        writer.join().unwrap();
        assert_eq!(store.versioned_snapshot().1, 2_000);
    }

    /// Every expected value comes from a Spark 4.2.0 run with that `TZ`.
    #[test]
    fn the_local_zone_is_the_one_java_picks() {
        let tz = |tz| local_zone_from(Some(tz), Some("/x/zoneinfo/Asia/Dubai"), None, None);
        for (input, expected) in [
            ("Asia/Kolkata", "Asia/Kolkata"),
            (":Asia/Tokyo", "Asia/Tokyo"),
            ("posix/Asia/Tokyo", "Asia/Tokyo"),
            ("UTC", "UTC"),
            ("Etc/UTC", "Etc/UTC"),
            ("PST", "PST"),
            ("EST5EDT", "EST5EDT"),
            ("GMT+5", "GMT+05:00"),
            // Unknown to Java: `GMT`, never the system zone.
            ("Mars/Base", "GMT"),
            ("+05:30", "GMT"),
            ("Z", "GMT"),
            // POSIX strings go to libc.
            ("UTC+5", "GMT-05:00"),
            ("CET-1CEST,M3.5.0,M10.5.0/3", "GMT+01:00"),
            ("EST5:30", "GMT-05:30"),
            ("<+03>-3", "GMT+03:00"),
            ("UTC0", "GMT"),
            ("utc", "GMT"),
            ("Asia/kolkata", "GMT"),
            // An empty `TZ` is no `TZ`.
            ("", "Asia/Dubai"),
        ] {
            assert_eq!(tz(input), expected, "TZ={input:?}");
        }
    }

    #[test]
    fn without_tz_the_local_zone_comes_from_the_system() {
        let link = "/usr/share/zoneinfo/Europe/Berlin";
        assert_eq!(
            local_zone_from(None, Some(link), None, None),
            "Europe/Berlin"
        );
        assert_eq!(
            local_zone_from(
                None,
                Some("/usr/share/zoneinfo/posix/Asia/Tokyo"),
                None,
                None
            ),
            "Asia/Tokyo"
        );
        assert_eq!(
            local_zone_from(None, Some("../usr/share/zoneinfo/Etc/UTC"), None, None),
            "Etc/UTC"
        );
        assert_eq!(
            local_zone_from(None, None, Some("Asia/Tokyo\n"), None),
            "Asia/Tokyo"
        );
        assert_eq!(
            local_zone_from(None, Some("/opt/oddity"), None, None),
            "UTC"
        );
        assert_eq!(
            local_zone_from(None, None, Some("Mars/Base\n"), None),
            "UTC"
        );
        assert_eq!(local_zone_from(None, None, None, None), "UTC");
    }

    /// Windows has neither file; its own zone comes last, after `TZ`.
    #[test]
    fn without_zone_files_the_platform_zone_decides() {
        let berlin = Some("Europe/Berlin");
        assert_eq!(local_zone_from(None, None, None, berlin), "Europe/Berlin");
        assert_eq!(
            local_zone_from(Some("Asia/Tokyo"), None, None, berlin),
            "Asia/Tokyo"
        );
        assert_eq!(
            local_zone_from(Some(""), None, None, berlin),
            "Europe/Berlin"
        );
        let link = Some("/usr/share/zoneinfo/Asia/Dubai");
        assert_eq!(local_zone_from(None, link, None, berlin), "Asia/Dubai");
        assert_eq!(local_zone_from(None, None, None, Some("Mars/Base")), "UTC");
    }

    #[test]
    fn windows_ignores_tz_like_the_jdk() {
        let ny = || Some("America/New_York".to_owned());
        assert_eq!(zone_env(true, ny()), None);
        assert_eq!(zone_env(false, ny()).as_deref(), Some("America/New_York"));
        assert_eq!(zone_env(false, None), None);
        // A Windows host set to Berlin with an inherited TZ: Berlin, as Java.
        let berlin = Some("Europe/Berlin");
        let tz = zone_env(true, ny());
        assert_eq!(
            local_zone_from(tz.as_deref(), None, None, berlin),
            "Europe/Berlin"
        );
    }

    #[test]
    fn an_unset_zone_is_local_for_queries_and_stays_unset_in_the_store() {
        let store = ConfStore::with_local_zone(Config::default(), "Asia/Kolkata");
        let key = "spark.sql.session.timeZone";
        assert_eq!(store.value(key).as_deref(), Some("Asia/Kolkata"));
        assert_eq!(
            store.value("krishiv.sql.session.timeZone").as_deref(),
            Some("Asia/Kolkata")
        );
        assert_eq!(get(&store.snapshot(), key), None);
        assert_eq!(
            get(&store.query_snapshot().0, key).as_deref(),
            Some("Asia/Kolkata")
        );
        // A set zone wins, and `RESET` goes back to local.
        store.update(|c| c.set(key, "+05:30").map(drop)).unwrap();
        assert_eq!(store.value(key).as_deref(), Some("+05:30"));
        assert_eq!(
            get(&store.query_snapshot().0, key).as_deref(),
            Some("+05:30")
        );
        store.reset_key(key);
        assert_eq!(store.value(key).as_deref(), Some("Asia/Kolkata"));
    }
}
