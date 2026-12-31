// SPDX-License-Identifier: Apache-2.0
//! Python data sources (Spark's `handleRegisterUserDefinedDataSource` and `transformReadRel`).
//!
//! `register_data_source` (command 12) carries a pickled `DataSource` class; [`python_data_source`]
//! reads it into a [`PythonDataSource`] the host registers under its session. A `Read.DataSource`
//! whose format is a name the session registered ([`super::TranslateConf::python_sources`]) becomes
//! a [`DataSourceRead`]: the translator is synchronous and creating the source runs client code, so
//! the host creates it between the two translations (`translate/local.rs`) and answers the name of
//! the table that scans it.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use krishiv_common::error::LegacyErrorTemp1306;
use krishiv_common::secret::OptionValue;
use krishiv_types::StructType;

use super::Result;
use super::errors::not_set;
use crate::proto::v4_3 as pb;
use crate::proto::v4_3::common_inline_user_defined_data_source::DataSource;

/// The config Spark's message names as the way to skip the check (`LEGACY_PATH_OPTION_BEHAVIOR`).
const PATH_OPTION_CONF: &str = "spark.sql.legacy.pathOptionBehavior.enabled";

/// A Python data source class a client registers (`spark.dataSource.register`).
#[derive(Clone, PartialEq, Eq)]
pub struct PythonDataSource {
    /// The registered name, as the client sent it; Spark finds it in any case.
    pub name: String,
    /// The cloudpickled `DataSource` class.
    pub command: Vec<u8>,
    /// The client's Python version, `major.minor`.
    pub python_ver: String,
}

impl fmt::Debug for PythonDataSource {
    /// No payload bytes: the command is client code.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PythonDataSource")
            .field("name", &self.name)
            .field("command_len", &self.command.len())
            .field("python_ver", &self.python_ver)
            .finish()
    }
}

/// A read of a registered Python data source: what the host needs to create it.
#[derive(Clone, PartialEq)]
pub struct DataSourceRead {
    /// The registered name, lower-cased.
    pub name: String,
    /// The reader's options with lower-cased keys, the paths of `load(..)` folded in: one path is
    /// the option `path`, several are `paths`, a JSON array.
    pub options: BTreeMap<String, OptionValue>,
    /// The user's schema; without one the source's own `schema()` is asked.
    pub schema: Option<StructType>,
    /// The plan id of the relation, the identity of one `DataFrame` across its requests.
    pub plan_id: Option<i64>,
}

impl fmt::Debug for DataSourceRead {
    /// The option names only: a value or a path can hold a credential inside other text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSourceRead")
            .field("name", &self.name)
            .field("options", &self.options.keys().collect::<Vec<_>>())
            .field("schema", &self.schema)
            .field("plan_id", &self.plan_id)
            .finish()
    }
}

/// Reads the class of a `register_data_source` command.
///
/// # Errors
///
/// `CONNECT_INVALID_PLAN.ONEOF_NOT_SET` when the message carries no data source.
pub fn python_data_source(
    source: &pb::CommonInlineUserDefinedDataSource,
) -> Result<PythonDataSource> {
    let Some(DataSource::PythonDataSource(python)) = &source.data_source else {
        return Err(not_set(
            "spark.connect.CommonInlineUserDefinedDataSource",
            "DATASOURCE_NOT_SET",
        ));
    };
    Ok(PythonDataSource {
        name: source.name.clone(),
        command: python.command.clone(),
        python_ver: python.python_ver.clone(),
    })
}

/// The options a source sees: Spark's `CaseInsensitiveMap` of the reader's options and, as
/// `DataSourceV2Utils.getOptionsWithPaths` adds them, the paths given to `load`.
///
/// # Errors
///
/// `_LEGACY_ERROR_TEMP_1306` when `load` has paths and the reader a `path` or `paths` option.
pub(super) fn source_options(
    options: &BTreeMap<String, String>,
    paths: &[String],
) -> Result<BTreeMap<String, OptionValue>> {
    let mut lowered: BTreeMap<String, OptionValue> = options
        .iter()
        .map(|(k, v)| (k.to_lowercase(), OptionValue::from_user(k, v.as_str())))
        .collect();
    if paths.is_empty() {
        return Ok(lowered);
    }
    if lowered.contains_key("path") || lowered.contains_key("paths") {
        return Err(LegacyErrorTemp1306 {
            config: PATH_OPTION_CONF.to_owned(),
        }
        .into());
    }
    if let [path] = paths {
        lowered.insert(
            "path".to_owned(),
            OptionValue::from_user("path", path.as_str()),
        );
    } else {
        lowered.insert(
            "paths".to_owned(),
            OptionValue::from_user("paths", json_array(paths).as_str()),
        );
    }
    Ok(lowered)
}

/// The strings as Jackson's `writeValueAsString` writes an array: no spaces, `"`, `\` and the
/// control characters escaped, everything else as it is.
fn json_array(items: &[String]) -> String {
    let mut out = String::from("[");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        for c in item.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{8}' => out.push_str("\\b"),
                '\u{c}' => out.push_str("\\f"),
                c if c < ' ' => {
                    // Writing to a String cannot fail.
                    let _ = write!(out, "\\u{:04X}", u32::from(c));
                }
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push(']');
    out
}

#[cfg(test)]
mod tests;
