// SPDX-License-Identifier: Apache-2.0
//! The options of the `cloudFiles` format: incremental file ingestion with its own defaults.
//!
//! The source under it is [`FileSource`](super::file::FileSource); only the options differ from
//! Spark's file source: 1000 files per trigger by default, both limits together, a soft byte
//! limit, no `maxFileAge`, `includeExistingFiles`, `allowOverwrites`, and a `cleanSource` that works
//! by the age of the commit. Its own options carry the `cloudFiles.` prefix. Wildcards in the path
//! follow the loose rules of [`PathGlob`](super::path_glob::PathGlob); with `useStrictGlobber` the
//! caller's store matches them. Turning `cleanSource` on for a stream that ran without it also
//! cleans the files read before, their retention counted from its next commit.
//!
//! The rescued data column (`rescuedDataColumn`) is named here and filled by the format readers.
//! What the public pages say of it was read on 2026-12-25:
//! <https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema>.
//!
//! With `useNotifications` the files come from a queue the user made (`queueUrl`, `queueName`),
//! listed again every `backfillInterval`; the caller connects the queue ([`NotificationOptions`]).
//!
//! An option this build does not implement is refused by name, never ignored: a silent
//! default could skip files or read them twice.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::SecretString;
use krishiv_exec::Result;
use krishiv_types::equals_ignore_case;

use super::arrival;
use super::clean_policy::CleanPolicy;
use super::file::{CleanSource, FileSourceOptions, invalid_for};
use super::fingerprint::{self, SKIP_DUPLICATE_CONTENT};
use super::notifications::{
    DEFAULT_BACKFILL_INTERVAL_MS, MAX_FETCH_PARALLELISM, NotificationOptions, QueueAddress,
    QueueUrl,
};
use super::schema_evolution::SchemaEvolutionMode;
use super::time_string_ms;

const FORMAT: &str = "cloudFiles";
const PREFIX: &str = "cloudfiles.";
const RESCUED_COLUMN: &str = "rescuedDataColumn";
const READER_CASE_SENSITIVE: &str = "readerCaseSensitive";
const PREFERS_DECIMAL: &str = "prefersDecimal";
/// The rescued data column of a source that has one without naming it.
const DEFAULT_RESCUED_COLUMN: &str = "_rescued_data";
/// The formats whose readers can fill a rescued data column.
const RESCUING_FORMATS: [&str; 5] = ["avro", "csv", "json", "parquet", "xml"];
/// The default `cloudFiles.maxFilesPerTrigger`.
const DEFAULT_MAX_FILES: u64 = 1000;

/// Options of Spark's file source that `cloudFiles` has in its own form, with the prefix, or not at
/// all; passed on to the file format they would be ignored.
const SOURCE_OPTIONS: [&str; 8] = [
    "maxFilesPerTrigger",
    "maxBytesPerTrigger",
    "maxFileAge",
    "maxCachedFiles",
    "latestFirst",
    "fileNameOnly",
    "cleanSource",
    "sourceArchiveDir",
];

/// Options without the prefix that hold for `cloudFiles` too and that this build does not
/// implement for it: they select files or change the schema, so they are not passed on.
const GENERIC_NOT_YET: [&str; 4] = [
    "pathGlobFilter",
    "recursiveFileLookup",
    "modifiedAfter",
    "modifiedBefore",
];

/// Options of `cloudFiles` this build knows and does not implement.
const NOT_YET: [&str; 5] = [
    "schemaLocation",
    "schemaEvolutionMode",
    "pathRewrites",
    "resourceTag",
    "listOnStart",
];

/// The parsed options of a `cloudFiles` source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudFilesOptions {
    /// `cloudFiles.format`, in lower case: the format of the files.
    pub format: String,
    /// How the source selects files.
    pub source: FileSourceOptions,
    /// The directory to list: the path up to its first part with a wildcard. The store must list
    /// paths in the same form. Empty for a relative path that starts with a wildcard.
    pub input_dir: String,
    /// The options for the file format, for the caller to check against that format's own.
    pub format_options: BTreeMap<String, String>,
    /// The column for the data the schema cannot hold. [`parse`](Self::parse) sets the one the
    /// user names; [`for_mode`](Self::for_mode) adds the default one.
    pub rescued_column: Option<String>,
    /// Whether the readers match column names by case (`readerCaseSensitive`, default `true`): a
    /// column that differs only by case is then an unknown one, and rescued.
    pub reader_case_sensitive: bool,
    /// The queue that names new files, with `cloudFiles.useNotifications`. The caller connects it
    /// ([`FileSource::with_notifications`](super::file::FileSource::with_notifications)).
    pub notifications: Option<NotificationOptions>,
}

impl CloudFilesOptions {
    /// Parses the reader's options for the input `path`; names are case-insensitive.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a bad value, an unknown `cloudFiles.` option, or
    /// one that is not supported.
    pub fn parse(path: &str, options: &BTreeMap<String, String>) -> Result<Self> {
        let mut parsed = Self {
            format: String::new(),
            source: FileSourceOptions {
                max_files: Some(DEFAULT_MAX_FILES),
                max_bytes: None,
                soft_max_bytes: true,
                latest_first: false,
                max_file_age_ms: None,
                file_name_only: false,
                clean_source: CleanSource::Off,
                allow_overwrites: false,
                path_glob: None,
                include_existing_files: Some(true),
                skip_duplicate_content: fingerprint::parse_option(FORMAT, options)?,
                dedup: arrival::parse_options(FORMAT, options)?,
            },
            input_dir: String::new(),
            format_options: BTreeMap::new(),
            rescued_column: None,
            reader_case_sensitive: true,
            notifications: None,
        };
        let mut strict_globber = false;
        for (name, value) in options {
            let lower = name.to_ascii_lowercase();
            if let Some(own) = lower.strip_prefix(PREFIX) {
                parsed.own_option(own, name, value, &mut strict_globber)?;
            } else if let Some(known) = SOURCE_OPTIONS.iter().find(|o| o.eq_ignore_ascii_case(name))
            {
                return Err(invalid(
                    name,
                    value,
                    &format!(
                        "'{known}' without the prefix is not an option of this format; its options are named 'cloudFiles.<option>'"
                    ),
                ));
            } else if GENERIC_NOT_YET.iter().any(|o| o.eq_ignore_ascii_case(name)) {
                return Err(invalid(name, value, "the option is not supported yet"));
            } else if name.eq_ignore_ascii_case(RESCUED_COLUMN) {
                parsed.name_rescued_column(name, value)?;
            } else if name.eq_ignore_ascii_case(READER_CASE_SENSITIVE) {
                parsed.reader_case_sensitive = flag(name, value)?;
            } else if lower != "path"
                && !name.eq_ignore_ascii_case(SKIP_DUPLICATE_CONTENT)
                && !arrival::is_option(name)
            {
                parsed.format_options.insert(name.clone(), value.clone());
            }
        }
        if parsed.format.is_empty() {
            return Err(invalid(
                "cloudFiles.format",
                "",
                "it is required and names the format of the files, such as 'json'",
            ));
        }
        if parsed.format == "json" && !parsed.reader_case_sensitive {
            return Err(invalid(
                READER_CASE_SENSITIVE,
                "false",
                "JSON files are only read with names matched by case",
            ));
        }
        if let Some(column) = &parsed.rescued_column {
            parsed.check_rescued_column(column)?;
        }
        if !strict_globber {
            parsed.source.path_glob = FileSourceOptions::glob_of(path)
                .map_err(|reason| invalid("path", NOT_SHOWN, &reason))?;
        }
        parsed.input_dir = listed_dir(path).to_owned();
        // The last value wins, as for the options above.
        let of = |name: &str| {
            let found = options
                .iter()
                .rev()
                .find(|(n, _)| n.to_ascii_lowercase().strip_prefix(PREFIX) == Some(name));
            found.map(|(_, value)| value.as_str())
        };
        let policy = CleanPolicy::parse(
            &parsed.input_dir,
            of("cleansource"),
            of("cleansource.retentionduration"),
            of("cleansource.movedestination"),
        )
        .map_err(|e| invalid(e.option, &e.value, e.reason))?;
        if let Some(policy) = policy {
            parsed.source.clean_source = CleanSource::Policy(policy);
        }
        parsed.notifications = notifications(of)?;
        // With the strict globber the store matches the pattern, so a notified key has nothing to
        // be matched against.
        let wildcards = FileSourceOptions::glob_of(path).is_ok_and(|glob| glob.is_some());
        if strict_globber && wildcards && parsed.notifications.is_some() {
            return Err(invalid(
                "cloudFiles.useStrictGlobber",
                "true",
                "file notifications cannot follow a wildcard path with the strict globber",
            ));
        }
        Ok(parsed)
    }

    /// The options of a source in `mode`, its schema `inferred` or given by the user.
    ///
    /// Without a name from the user, `_rescued_data` is the rescued data column of a source with an
    /// inferred schema and of every source in the `rescue` mode. In the `none` mode data is rescued
    /// only when the user names the column. A format whose reader cannot rescue data has no default
    /// column.
    ///
    /// With type widening `prefersDecimal` is `true`, as the public page has it.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for the `rescue` mode with a format that cannot rescue
    /// data, for a corrupt record column with the default name, and for `prefersDecimal` set to
    /// `false` with type widening.
    pub fn for_mode(mut self, mode: SchemaEvolutionMode, inferred: bool) -> Result<Self> {
        let rescues = RESCUING_FORMATS.contains(&self.format.as_str());
        let by_default = match mode {
            SchemaEvolutionMode::Rescue => true,
            SchemaEvolutionMode::None => false,
            _ => inferred && rescues,
        };
        if self.rescued_column.is_none() && by_default {
            self.check_rescued_column(DEFAULT_RESCUED_COLUMN)?;
            self.rescued_column = Some(DEFAULT_RESCUED_COLUMN.to_owned());
        }
        if mode == SchemaEvolutionMode::AddNewColumnsWithTypeWidening {
            match self.format_option(PREFERS_DECIMAL) {
                Some(value) if !flag(PREFERS_DECIMAL, value)? => {
                    return Err(invalid(
                        PREFERS_DECIMAL,
                        value,
                        "it must be 'true' with the schema evolution mode \
                         addNewColumnsWithTypeWidening",
                    ));
                }
                // The other formats have no such option.
                None if matches!(self.format.as_str(), "json" | "xml") => {
                    self.format_options
                        .insert(PREFERS_DECIMAL.to_owned(), "true".to_owned());
                }
                _ => {}
            }
        }
        Ok(self)
    }

    /// Takes the name from `cloudFiles.rescuedDataColumn` or the option without the prefix.
    fn name_rescued_column(&mut self, name: &str, value: &str) -> Result<()> {
        if value.trim().is_empty() {
            return Err(invalid(name, value, "it must name a column"));
        }
        let column = self.rescued_column.get_or_insert_with(|| value.to_owned());
        if column != value {
            let reason = format!("the option is also given with the value '{column}'");
            return Err(invalid(name, value, &reason));
        }
        Ok(())
    }

    fn check_rescued_column(&self, column: &str) -> Result<()> {
        if !RESCUING_FORMATS.contains(&self.format.as_str()) {
            let reason = format!("data of the format '{}' cannot be rescued", self.format);
            return Err(invalid(RESCUED_COLUMN, column, &reason));
        }
        let corrupt = self
            .format_option("columnNameOfCorruptRecord")
            .unwrap_or("_corrupt_record");
        if matches!(self.format.as_str(), "csv" | "json" | "xml")
            && equals_ignore_case(corrupt, column)
        {
            return Err(invalid(
                RESCUED_COLUMN,
                column,
                "it is also the name of the column for corrupt records",
            ));
        }
        Ok(())
    }

    /// The last value of a format option, its name matched ignoring case.
    fn format_option(&self, name: &str) -> Option<&str> {
        let mut options = self.format_options.iter().rev();
        let found = options.find(|(n, _)| n.eq_ignore_ascii_case(name));
        found.map(|(_, value)| value.as_str())
    }

    /// Applies the option `cloudFiles.<own>`, `own` in lower case and `name` as the user wrote it.
    fn own_option(
        &mut self,
        own: &str,
        name: &str,
        value: &str,
        strict_globber: &mut bool,
    ) -> Result<()> {
        match own {
            "format" => value
                .trim()
                .to_ascii_lowercase()
                .clone_into(&mut self.format),
            "maxfilespertrigger" => {
                let files = value.trim().parse().ok().filter(|n| *n > 0);
                self.source.max_files =
                    Some(files.ok_or_else(|| {
                        invalid(name, value, "it must be a positive whole number")
                    })?);
            }
            "maxbytespertrigger" => {
                let bytes = parse_bytes(value).filter(|n| *n > 0);
                self.source.max_bytes = Some(bytes.ok_or_else(|| {
                    invalid(
                        name,
                        value,
                        "it must be a positive size, such as '10g' or '500m'",
                    )
                })?);
            }
            "maxfileage" => {
                let age = time_string_ms(value)
                    .ok()
                    .filter(|ms| *ms >= 0)
                    .or_else(|| parse_interval_ms(value));
                self.source.max_file_age_ms = Some(age.ok_or_else(|| {
                    invalid(
                        name,
                        value,
                        "it must be a duration, such as '14 days' or '36h'",
                    )
                })?);
            }
            "includeexistingfiles" => {
                self.source.include_existing_files = Some(flag(name, value)?);
            }
            "usestrictglobber" => *strict_globber = flag(name, value)?,
            "validateoptions" => {
                if !flag(name, value)? {
                    return Err(invalid(name, value, "options are always validated"));
                }
            }
            "rescueddatacolumn" => self.name_rescued_column(name, value)?,
            "allowoverwrites" => self.source.allow_overwrites = flag(name, value)?,
            // `false` asks for what this build does: directory listing.
            "usemanagedfileevents" | "useincrementallisting" => {
                if flag(name, value)? {
                    return Err(invalid(name, value, "only 'false' is supported yet"));
                }
            }
            // Read together, once the path is known.
            "cleansource"
            | "cleansource.retentionduration"
            | "cleansource.movedestination"
            | "usenotifications"
            | "queueurl"
            | "queuename"
            | "connectionstring"
            | "subscription"
            | "projectid"
            | "backfillinterval"
            | "fetchparallelism" => {}
            // Not shown: some of these options are credentials, such as `cloudFiles.clientSecret`.
            _ if NOT_YET.iter().any(|o| o.eq_ignore_ascii_case(own)) => {
                return Err(invalid(name, NOT_SHOWN, "the option is not supported yet"));
            }
            _ => {
                return Err(invalid(
                    name,
                    NOT_SHOWN,
                    "the option is unknown or not supported",
                ));
            }
        }
        Ok(())
    }
}

/// Stands for a value that can carry a credential.
pub(super) const NOT_SHOWN: &str = "(not shown)";

/// The options of file notifications; `of` finds an option by its name in lower case. The values are
/// checked without notifications too. No error shows the queue's URL or the
/// connection string: they can carry a credential.
fn notifications<'a>(of: impl Fn(&str) -> Option<&'a str>) -> Result<Option<NotificationOptions>> {
    const USE: &str = "cloudFiles.useNotifications";
    let backfill_interval_ms = match of("backfillinterval") {
        None => DEFAULT_BACKFILL_INTERVAL_MS,
        Some(value) => time_string_ms(value)
            .ok()
            .or_else(|| parse_interval_ms(value))
            .filter(|ms| *ms > 0)
            .ok_or_else(|| {
                invalid(
                    "cloudFiles.backfillInterval",
                    value,
                    "it must be a positive duration, such as '1 day' or '6h'",
                )
            })?,
    };
    let fetch_parallelism = match of("fetchparallelism") {
        None => 1,
        Some(value) => value
            .trim()
            .parse()
            .ok()
            .filter(|n| (1..=MAX_FETCH_PARALLELISM).contains(n))
            .ok_or_else(|| {
                invalid(
                    "cloudFiles.fetchParallelism",
                    value,
                    &format!("it must be a whole number from 1 to {MAX_FETCH_PARALLELISM}"),
                )
            })?,
    };
    let on = of("usenotifications").map_or(Ok(false), |value| flag(USE, value))?;
    let queue = queue_address(&of)?;
    match (on, queue) {
        (false, Some((option, _))) => Err(invalid(
            option,
            NOT_SHOWN,
            "it needs 'cloudFiles.useNotifications' = 'true'",
        )),
        (false, None) => Ok(None),
        (true, None) => Err(invalid(
            USE,
            "true",
            "it needs 'cloudFiles.queueUrl' (Amazon SQS), 'cloudFiles.queueName' (Azure) or 'cloudFiles.subscription' (Google Cloud), a queue that already receives the events of the input's bucket or container; creating one is not supported",
        )),
        (true, Some((_, queue))) => Ok(Some(NotificationOptions {
            queue,
            backfill_interval_ms,
            fetch_parallelism,
        })),
    }
}

/// The queue that the options name, with the option that names it.
fn queue_address<'a>(
    of: &impl Fn(&str) -> Option<&'a str>,
) -> Result<Option<(&'static str, QueueAddress)>> {
    const URL: &str = "cloudFiles.queueUrl";
    const NAME: &str = "cloudFiles.queueName";
    const CONNECTION: &str = "cloudFiles.connectionString";
    const SUBSCRIPTION: &str = "cloudFiles.subscription";
    const PROJECT: &str = "cloudFiles.projectId";
    let given = |option: &str, own: &str| match of(own).map(str::trim) {
        Some("") => Err(invalid(option, NOT_SHOWN, "it is empty")),
        value => Ok(value.map(str::to_owned)),
    };
    let connection_string = given(CONNECTION, "connectionstring")?;
    let project = given(PROJECT, "projectid")?;
    let (url, name) = (given(URL, "queueurl")?, given(NAME, "queuename")?);
    if let Some(subscription) = given(SUBSCRIPTION, "subscription")? {
        let other = [
            (URL, url.is_some()),
            (NAME, name.is_some()),
            (CONNECTION, connection_string.is_some()),
        ];
        if let Some((other, _)) = other.iter().find(|(_, given)| *given) {
            return Err(invalid(
                SUBSCRIPTION,
                NOT_SHOWN,
                &format!("it cannot be used together with '{other}'"),
            ));
        }
        let address = QueueAddress::PubSub {
            subscription,
            project,
        };
        return Ok(Some((SUBSCRIPTION, address)));
    }
    if project.is_some() {
        return Err(invalid(
            PROJECT,
            NOT_SHOWN,
            "it needs 'cloudFiles.subscription'",
        ));
    }
    match (url, name) {
        (Some(_), Some(_)) => Err(invalid(
            NAME,
            NOT_SHOWN,
            "it cannot be used together with 'cloudFiles.queueUrl'",
        )),
        (None, Some(name)) => {
            let connection_string = connection_string.map(SecretString::new);
            Ok(Some((
                NAME,
                QueueAddress::Azure {
                    name,
                    connection_string,
                },
            )))
        }
        (_, None) if connection_string.is_some() => Err(invalid(
            CONNECTION,
            NOT_SHOWN,
            "it needs 'cloudFiles.queueName'",
        )),
        (Some(url), None) => Ok(Some((URL, QueueAddress::Url(QueueUrl::new(url))))),
        (None, None) => Ok(None),
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    invalid_for(FORMAT, option, value, reason)
}

fn flag(name: &str, value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid(name, value, "it must be 'true' or 'false'")),
    }
}

/// A byte string: a whole number with an optional binary unit, `10g` or `10gb`; bytes without one.
fn parse_bytes(text: &str) -> Option<u64> {
    let text = text.trim().to_ascii_lowercase();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    let shift = match unit.trim_start() {
        "" | "b" => 0,
        "k" | "kb" => 10,
        "m" | "mb" => 20,
        "g" | "gb" => 30,
        "t" | "tb" => 40,
        "p" | "pb" => 50,
        _ => return None,
    };
    digits.parse::<u64>().ok()?.checked_mul(1u64 << shift)
}

/// An interval of fixed-length units, `14 days` or `interval 1 day 12 hours`, in milliseconds.
fn parse_interval_ms(text: &str) -> Option<i64> {
    let text = text.trim().to_ascii_lowercase();
    let text = text.strip_prefix("interval ").unwrap_or(&text);
    let words: Vec<&str> = text.split_whitespace().collect();
    let (pairs, []) = words.as_chunks::<2>() else {
        return None;
    };
    if pairs.is_empty() {
        return None;
    }
    let mut total = 0i64;
    for [number, unit] in pairs {
        let ms: i64 = match unit.strip_suffix('s').unwrap_or(unit) {
            "week" => 7 * 86_400_000,
            "day" => 86_400_000,
            "hour" => 3_600_000,
            "minute" => 60_000,
            "second" => 1000,
            "millisecond" => 1,
            _ => return None,
        };
        let number = i64::from(number.parse::<u32>().ok()?);
        total = total.checked_add(number.checked_mul(ms)?)?;
    }
    Some(total)
}

/// `path` up to the last `/` before its first wildcard; all of it without one.
fn listed_dir(path: &str) -> &str {
    let Some(wildcard) = path.find(['*', '?', '[', '{']) else {
        return path;
    };
    // In a pattern `\` takes the next character literally, so the text before one is the limit.
    let plain = path[..wildcard].find('\\').unwrap_or(wildcard);
    path[..plain].rfind('/').map_or("", |end| &path[..=end])
}
