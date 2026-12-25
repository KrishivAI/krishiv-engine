// SPDX-License-Identifier: Apache-2.0
//! The options of the `cloudFiles` format: incremental file ingestion with its own defaults.
//!
//! The source under it is [`FileSource`](super::file::FileSource); only the options differ from
//! Spark's file source: 1000 files per trigger by default, both limits together, a soft byte
//! limit, no `maxFileAge`, `includeExistingFiles`, `allowOverwrites`, and a `cleanSource` that works
//! by the age of the commit. Its own options carry the `cloudFiles.` prefix. Wildcards in the path
//! follow the loose rules of [`PathGlob`](super::path_glob::PathGlob); with `useStrictGlobber` the
//! caller's store matches them. Turning `cleanSource` on for a stream that ran without it also
//! cleans the files read before, their retention counted from its next commit. An option this build does not implement is refused by name, never ignored: a silent
//! default could skip files or read them twice.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_exec::Result;

use super::clean_policy::CleanPolicy;
use super::file::{CleanSource, FileSourceOptions, invalid_for, parse_duration_ms};
use super::fingerprint::{self, SKIP_DUPLICATE_CONTENT};

const FORMAT: &str = "cloudFiles";
const PREFIX: &str = "cloudfiles.";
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
const GENERIC_NOT_YET: [&str; 5] = [
    "pathGlobFilter",
    "recursiveFileLookup",
    "modifiedAfter",
    "modifiedBefore",
    "rescuedDataColumn",
];

/// Options of `cloudFiles` this build knows and does not implement.
const NOT_YET: [&str; 7] = [
    "schemaLocation",
    "schemaEvolutionMode",
    "rescuedDataColumn",
    "fetchParallelism",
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
            },
            input_dir: String::new(),
            format_options: BTreeMap::new(),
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
            } else if lower != "path" && !name.eq_ignore_ascii_case(SKIP_DUPLICATE_CONTENT) {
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
        if !strict_globber {
            parsed.source.path_glob = FileSourceOptions::glob_of(path)
                .map_err(|reason| invalid("path", path, &reason))?;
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
        Ok(parsed)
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
                let age = parse_duration_ms(value).or_else(|| parse_interval_ms(value));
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
            "allowoverwrites" => self.source.allow_overwrites = flag(name, value)?,
            // `false` asks for what this build does: directory listing.
            "usenotifications" | "usemanagedfileevents" | "useincrementallisting" => {
                if flag(name, value)? {
                    return Err(invalid(name, value, "only 'false' is supported yet"));
                }
            }
            // Read together, once the path is known.
            "cleansource" | "cleansource.retentionduration" | "cleansource.movedestination" => {}
            _ if NOT_YET.iter().any(|o| o.eq_ignore_ascii_case(own)) => {
                return Err(invalid(name, value, "the option is not supported yet"));
            }
            _ => {
                return Err(invalid(
                    name,
                    value,
                    "the option is unknown or not supported",
                ));
            }
        }
        Ok(())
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
