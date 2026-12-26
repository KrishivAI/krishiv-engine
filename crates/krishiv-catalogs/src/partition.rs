// SPDX-License-Identifier: Apache-2.0
//! One partition of a Hive-style table, as the Hive metastore and AWS Glue both describe it: its values as text and
//! where and how its files are stored, which can differ from the table's own location, format and serde.

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivCatalogLimitExceeded, KrishivError};

/// A partition a catalog listed, its location already through the location rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogPartition {
    /// The value of each partition key, in the order of the keys, as the catalog spells it.
    pub values: Vec<String>,
    /// Where this partition's files are.
    pub location: String,
    /// The Hadoop input format class of this partition, when it records one.
    pub input_format: Option<String>,
    /// The serde class of this partition, when it records one.
    pub serde: Option<String>,
    /// The serde's parameters (delimiters, for a text format).
    pub serde_parameters: BTreeMap<String, String>,
    /// The partition's own parameters, which reach a text serde over all others.
    pub parameters: BTreeMap<String, String>,
}

/// The error for a table with more partitions than `krishiv.catalog.maxPartitions`. `found` is a count, or "more
/// than N" when the listing stopped there. A listing is refused rather than cut short, which would lose rows.
pub(crate) fn over_limit(relation: &str, max: usize, found: &str) -> KrishivError {
    KrishivCatalogLimitExceeded {
        source: format!("The partition list of {relation}"),
        limit: format!("{max} partitions"),
        value: format!("{found} partitions"),
        config: "`krishiv.catalog.maxPartitions`".to_owned(),
    }
    .into()
}

/// The reader's name for the serde of text files, or `None` for another format or serde.
pub(crate) fn serde_of(input_format: Option<&str>, serde: Option<&str>) -> Option<&'static str> {
    let class = |c: Option<&str>| {
        c.and_then(|c| c.rsplit('.').next())
            .map(str::to_ascii_lowercase)
    };
    if class(input_format).as_deref() != Some("textinputformat") {
        return None;
    }
    match class(serde)?.as_str() {
        "lazysimpleserde" => Some("lazy"),
        "opencsvserde" => Some("csv"),
        _ => None,
    }
}
