// SPDX-License-Identifier: Apache-2.0
//! `DataFrameReader::changes` (Spark 4.2's `spark.read.changes`): the checks of its options, and the refusal of a catalog
//! that serves no change data.

use krishiv_common::config::{ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::{
    InternalError, InvalidCdcOptionConflictingRangeTypes, InvalidCdcOptionInvalidDeduplicationMode,
    InvalidCdcOptionInvalidTimestamp, InvalidCdcOptionMissingStartingTimestamp,
    InvalidCdcOptionMissingStartingVersion, LegacyErrorTemp1189, LegacyErrorTemp3206,
    UnsupportedFeatureChangeDataCapture,
};

use super::*;

const DEDUPLICATION_MODES: [&str; 3] = ["none", "dropCarryovers", "netChanges"];

impl DataFrameReader {
    /// The row-level changes of the table `name` (PySpark 4.2's `read.changes`), over the range the options
    /// `startingVersion` / `endingVersion` or `startingTimestamp` / `endingTimestamp` give.
    ///
    /// No catalog of this engine serves change data this way yet, so a call whose options are valid fails as Spark's
    /// does for such a catalog. A Delta table's change data feed is read with SQL's `table_changes`, or with the
    /// `readChangeFeed` option.
    ///
    /// ```
    /// use krishiv_common::error::ErrorClass;
    /// # let s = krishiv_session::Session::new()?;
    /// let e = s.read().option("startingVersion", "1").changes("t").unwrap_err();
    /// assert_eq!(e.error_class(), "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `_LEGACY_ERROR_TEMP_1189` for a reader with a schema, `PARSE_SYNTAX_ERROR` for a name that does not parse,
    /// `INVALID_CDC_OPTION.*` and `_LEGACY_ERROR_TEMP_3206` for a wrong option, and otherwise
    /// `UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE`, whether the table exists or not.
    pub fn changes(self, name: &str) -> Result<DataFrame, KrishivError> {
        if self.schema.is_some() {
            return Err(LegacyErrorTemp1189 {
                operation: "changes".to_owned(),
            }
            .into());
        }
        let id = krishiv_sql::parse_multipart_identifier(name, &self.session.parser_options())
            .map_err(|e| e.error)?;
        self.check_change_options()?;
        let first = match id.parts.as_slice() {
            [first, _, ..] => Some(first.value.as_str()),
            _ => None,
        };
        Err(UnsupportedFeatureChangeDataCapture {
            catalog_name: self.catalog_of(first),
        }
        .into())
    }

    /// The catalog a name is looked up in: its first part when that names a catalog, else the current one.
    fn catalog_of(&self, first: Option<&str>) -> String {
        match first {
            Some(c) if self.session.is_catalog_name(c) => self
                .session
                .declared_catalogs()
                .canonical(c)
                .unwrap_or_else(|| c.to_ascii_lowercase()),
            _ => self.session.state.catalog.current_catalog(),
        }
    }

    /// Spark's `ChangelogContextUtils.fromOptions`, in its order: which of two wrong options is reported depends on it.
    fn check_change_options(&self) -> Result<(), KrishivError> {
        let get = |key: &str| {
            self.options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.as_plain().map_or_else(|| v.to_string(), str::to_owned))
        };
        let check_bool = |key: &str| match get(key) {
            Some(value)
                if !value.eq_ignore_ascii_case("true") && !value.eq_ignore_ascii_case("false") =>
            {
                Err(KrishivError::from(LegacyErrorTemp3206 { value }))
            }
            _ => Ok(()),
        };
        check_bool("startingBoundInclusive")?;
        check_bool("endingBoundInclusive")?;
        if let Some(mode) = get("deduplicationMode")
            && !DEDUPLICATION_MODES
                .iter()
                .any(|m| m.eq_ignore_ascii_case(&mode))
        {
            return Err(InvalidCdcOptionInvalidDeduplicationMode { mode }.into());
        }
        check_bool("computeUpdates")?;

        let versions = (get("startingVersion"), get("endingVersion"));
        let timestamps = (get("startingTimestamp"), get("endingTimestamp"));
        match (versions, timestamps) {
            ((None, None), (None, None)) | ((Some(_), _), (None, None)) => Ok(()),
            ((None, Some(_)), (None, None)) => {
                Err(InvalidCdcOptionMissingStartingVersion {}.into())
            }
            ((None, None), (None, Some(_))) => {
                Err(InvalidCdcOptionMissingStartingTimestamp {}.into())
            }
            ((None, None), (Some(start), end)) => {
                self.check_timestamp(start)?;
                end.map_or(Ok(()), |t| self.check_timestamp(t))
            }
            _ => Err(InvalidCdcOptionConflictingRangeTypes {}.into()),
        }
    }

    /// Refuses text that Spark's non-ANSI cast to a timestamp, in the session's time zone, reads as NULL.
    fn check_timestamp(&self, timestamp: String) -> Result<(), KrishivError> {
        let conf = self.session.state.conf.effective();
        let zone = conf
            .get(&SESSION_TIME_ZONE)
            .and_then(ConfigValue::as_str)
            .unwrap_or("UTC");
        let zone = krishiv_kernels::datetime::resolve_zone(zone.trim()).map_err(|e| {
            KrishivError::from(InternalError {
                message: e.to_string(),
            })
        })?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        let today = krishiv_kernels::text::today_in(now, &zone);
        match krishiv_kernels::text::spark_string_to_timestamp(&timestamp, &zone, today)? {
            Some(_) => Ok(()),
            None => Err(InvalidCdcOptionInvalidTimestamp { timestamp }.into()),
        }
    }
}
