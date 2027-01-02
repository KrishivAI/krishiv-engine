// SPDX-License-Identifier: Apache-2.0
//! The write options, named as lance-spark names them. Options it does not know are ignored, as
//! lance-spark ignores them.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use lance_file::version::{ConcreteFileVersion, LanceFileVersion};
use lance_table_runtime::WriteParams;

use crate::table::{invalid, positive};

/// The options of one write.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LanceWriteOptions {
    /// `max_row_per_file` (lance-spark's spelling): the most rows of one data file.
    max_rows_per_file: Option<usize>,
    /// `max_bytes_per_file`: a file is closed at the first batch that takes it past this size.
    max_bytes_per_file: Option<usize>,
    /// `file_format_version`; `None` is Lance's `stable`.
    file_version: Option<LanceFileVersion>,
    /// `enable_stable_row_ids`. An existing table keeps its own setting.
    pub(crate) stable_row_ids: Option<bool>,
}

impl LanceWriteOptions {
    /// The options among `options`, whose keys match in any case.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not valid.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let mut write = Self::default();
        for (key, text) in options {
            let key = key.to_ascii_lowercase();
            match key.as_str() {
                "max_row_per_file" => write.max_rows_per_file = Some(positive(&key, text)?),
                "max_bytes_per_file" => write.max_bytes_per_file = Some(positive(&key, text)?),
                "file_format_version" => {
                    let expected = "expected stable or a version such as 2.2";
                    let version: LanceFileVersion = text
                        .trim()
                        .parse()
                        .map_err(|_| invalid(&key, text, expected))?;
                    // Lance still parses the legacy format, which cannot be read back here.
                    if matches!(version.resolve(), ConcreteFileVersion::V1) {
                        return Err(invalid(&key, text, expected));
                    }
                    write.file_version = Some(version);
                }
                "enable_stable_row_ids" => {
                    write.stable_row_ids = Some(match text.trim().to_ascii_lowercase().as_str() {
                        "true" => true,
                        "false" => false,
                        _ => return Err(invalid(&key, text, "expected true or false")),
                    });
                }
                _ => {}
            }
        }
        Ok(write)
    }

    /// Puts the options into Lance's parameters.
    pub(crate) fn apply(&self, params: &mut WriteParams) {
        if let Some(rows) = self.max_rows_per_file {
            params.max_rows_per_file = rows;
        }
        if let Some(bytes) = self.max_bytes_per_file {
            params.max_bytes_per_file = bytes;
        }
        if self.file_version.is_some() {
            params.data_storage_version = self.file_version;
        }
        if let Some(stable) = self.stable_row_ids {
            params.enable_stable_row_ids = stable;
        }
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<LanceWriteOptions, KrishivError> {
        let options = options.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        LanceWriteOptions::parse(&options.collect())
    }

    #[test]
    fn options_match_in_any_case_and_unknown_ones_are_ignored() {
        let read = parse(&[
            ("Max_Row_Per_File", "2"),
            ("max_bytes_per_file", "10"),
            ("file_format_version", "2.1"),
            ("enable_stable_row_ids", "TRUE"),
            ("batch_size", "x"),
        ])
        .unwrap();
        assert_eq!(
            read,
            LanceWriteOptions {
                max_rows_per_file: Some(2),
                max_bytes_per_file: Some(10),
                file_version: Some(LanceFileVersion::V2_1),
                stable_row_ids: Some(true),
            }
        );
    }

    #[test]
    fn a_bad_value_is_refused() {
        for (key, value) in [
            ("max_row_per_file", "0"),
            ("max_row_per_file", "x"),
            ("max_bytes_per_file", "-1"),
            ("file_format_version", "9.9"),
            ("enable_stable_row_ids", "yes"),
        ] {
            let error = parse(&[(key, value)]).unwrap_err();
            assert_eq!(
                error.error_class(),
                ErrorClass::KrishivInvalidFormatOptionValue,
                "{key}={value}"
            );
        }
    }
}
