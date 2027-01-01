// SPDX-License-Identifier: Apache-2.0
//! [`TableDescription`], what a declared table tells `DESCRIBE` and `SHOW`.

use std::collections::BTreeMap;

#[cfg(doc)]
use krishiv_plan::analyzer::TableMeta;

/// A declared table as `DESCRIBE` and `SHOW` print it, beyond the columns in its [`TableMeta`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct TableDescription {
    /// The partition fields in order.
    pub partitioning: Vec<PartitionField>,
    /// Whether the table has had another partitioning.
    pub evolved_partitioning: bool,
    /// The table's `comment` property.
    pub comment: Option<String>,
    /// The table's root location.
    pub location: String,
    /// The `owner` property.
    pub owner: Option<String>,
    /// The properties the catalog lists: its reserved ones left out.
    pub properties: BTreeMap<String, String>,
    /// The rows of the current version.
    pub rows: u64,
}

/// One partition field of a [`TableDescription`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionField {
    /// The partition field's own name (`d_day`).
    pub name: String,
    /// The column it reads.
    pub column: String,
    /// What it does to the column's value.
    pub transform: PartitionTransform,
}

impl PartitionField {
    /// The field `name`, `transform` of `column`.
    #[must_use]
    pub fn new(name: String, column: String, transform: PartitionTransform) -> Self {
        Self {
            name,
            column,
            transform,
        }
    }
}

/// The transform of a [`PartitionField`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionTransform {
    /// The column's own value.
    Identity,
    /// `bucket(n, column)`.
    Bucket(u32),
    /// `truncate(width, column)`.
    Truncate(u32),
    /// `years(column)`.
    Years,
    /// `months(column)`.
    Months,
    /// `days(column)`.
    Days,
    /// `hours(column)`.
    Hours,
}
