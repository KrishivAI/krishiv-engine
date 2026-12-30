// SPDX-License-Identifier: Apache-2.0
//! The write options of a Hudi table, by the names Hudi's Spark data source gives them.
//!
//! The defaults are Spark's of Hudi 1.2.1, not the library's: partition folders carry values only, and
//! there is no record index. An option that neither the library honours nor is known to leave the table's
//! content alone is refused.

use std::collections::BTreeMap;

use hudi_core::config::table::TableTypeValue;
use krishiv_common::error::KrishivError;

use crate::error::unsupported;
use crate::options::invalid;

const OPERATION: &str = "hoodie.datasource.write.operation";
const URL_ENCODE: &str = "hoodie.datasource.write.partitionpath.urlencode";
const HIVE_STYLE: &str = "hoodie.datasource.write.hive_style_partitioning";
const KEY_GENERATOR: &str = "hoodie.datasource.write.keygenerator.class";
/// The package of Hudi's key generators.
const KEY_GENERATORS: &str = "org.apache.hudi.keygen.";

/// Settings the library reads from the options of an open table.
const PASSED_ON: [&str; 17] = [
    "hoodie.bloom.index.filter.dynamic.max.entries",
    "hoodie.bloom.index.filter.type",
    "hoodie.compact.inline",
    "hoodie.compact.inline.max.delta.commits",
    "hoodie.copyonwrite.insert.auto.split",
    "hoodie.copyonwrite.insert.split.size",
    "hoodie.copyonwrite.record.size.estimate",
    "hoodie.index.bloom.fpp",
    "hoodie.index.bloom.num_entries",
    "hoodie.keep.max.commits",
    "hoodie.keep.min.commits",
    "hoodie.metadata.compact.max.delta.commits",
    "hoodie.parquet.block.size",
    "hoodie.parquet.bloom.filter.enabled",
    "hoodie.parquet.compression.codec",
    "hoodie.parquet.max.file.size",
    "hoodie.parquet.page.size",
];

/// How Spark spreads and serves a write, which says nothing about the table.
const NO_EFFECT: [&str; 5] = [
    "hoodie.embed.timeline.server",
    "hoodie.datasource.write.row.writer.enable",
    "hoodie.datasource.write.commitmeta.key.prefix",
    "hoodie.write.task.parallelism",
    "hoodie.parquet.small.file.limit",
];

/// What to do with the rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    Upsert,
    Insert,
    Overwrite,
    OverwritePartitions,
    Delete,
}

/// The write options of a Hudi table. What is `None` was not given.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HudiWriteOptions {
    pub(crate) table_name: Option<String>,
    pub(crate) key_generator: Option<String>,
    pub(crate) table_type: Option<TableTypeValue>,
    pub(crate) record_key: Option<Vec<String>>,
    pub(crate) partitions: Option<Vec<String>>,
    pub(crate) ordering: Option<Vec<String>>,
    pub(crate) hive_style: Option<bool>,
    pub(crate) url_encode: Option<bool>,
    pub(crate) version: Option<isize>,
    pub(crate) metadata: Option<bool>,
    pub(crate) record_index: Option<bool>,
    pub(crate) column_stats: Option<bool>,
    pub(crate) operation: Option<Operation>,
    /// Settings for the library, under their own names.
    pub(crate) passed: BTreeMap<String, String>,
}

impl HudiWriteOptions {
    /// The options among `options`, whose keys match in any case. Keys that are not Hudi's are left to the
    /// caller.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not valid, `KRISHIV_UNSUPPORTED_FEATURE`
    /// for a Hudi option that would change the table and is not supported.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let mut out = Self::default();
        for (key, value) in options {
            let key = key.to_ascii_lowercase();
            if !key.starts_with("hoodie.") {
                continue;
            }
            out.set(&key, value.trim())?;
        }
        Ok(out)
    }

    fn set(&mut self, key: &str, value: &str) -> Result<(), KrishivError> {
        match key {
            "hoodie.table.name" | "hoodie.datasource.write.table.name" => {
                self.table_name = Some(value.to_owned());
            }
            "hoodie.datasource.write.table.type"
            | "hoodie.datasource.write.storage.type"
            | "hoodie.table.type" => {
                self.table_type = Some(match value.to_ascii_uppercase().as_str() {
                    "COPY_ON_WRITE" => TableTypeValue::CopyOnWrite,
                    "MERGE_ON_READ" => TableTypeValue::MergeOnRead,
                    _ => {
                        return Err(invalid(
                            key,
                            value,
                            "expected COPY_ON_WRITE or MERGE_ON_READ",
                        ));
                    }
                });
            }
            "hoodie.datasource.write.recordkey.field" | "hoodie.table.recordkey.fields" => {
                self.record_key = Some(names(value));
            }
            "hoodie.datasource.write.partitionpath.field" | "hoodie.table.partition.fields" => {
                self.partitions = Some(names(value));
            }
            "hoodie.datasource.write.precombine.field"
            | "hoodie.table.precombine.field"
            | "hoodie.table.ordering.fields" => self.ordering = Some(names(value)),
            HIVE_STYLE => self.hive_style = Some(flag(key, value)?),
            URL_ENCODE => self.url_encode = Some(flag(key, value)?),
            "hoodie.write.table.version" => {
                self.version = Some(match value {
                    "8" => 8,
                    "9" => 9,
                    _ => return Err(unsupported(format!("writing Hudi table version {value}"))),
                });
            }
            "hoodie.metadata.enable" => self.metadata = Some(flag(key, value)?),
            "hoodie.metadata.record.index.enable"
            | "hoodie.metadata.global.record.level.index.enable" => {
                self.record_index = Some(flag(key, value)?);
            }
            "hoodie.metadata.index.column.stats.enable" => {
                self.column_stats = Some(flag(key, value)?);
            }
            OPERATION => self.operation = Some(operation(value)?),
            // Its fields are checked against the table's, or the new table's.
            KEY_GENERATOR => {
                if !matches!(
                    value.strip_prefix(KEY_GENERATORS),
                    Some(
                        "SimpleKeyGenerator" | "ComplexKeyGenerator" | "NonpartitionedKeyGenerator"
                    )
                ) {
                    return Err(unsupported(format!("the Hudi key generator {value}")));
                }
                self.key_generator = Some(value.to_owned());
            }
            _ if PASSED_ON.contains(&key) => {
                self.passed.insert(key.to_owned(), value.to_owned());
            }
            _ if NO_EFFECT.contains(&key) || key.ends_with(".shuffle.parallelism") => {}
            // Turned off is what this writer does anyway.
            _ if key.ends_with(".enable") && value.eq_ignore_ascii_case("false") => {}
            _ => return Err(unsupported(format!("the Hudi write option {key}"))),
        }
        Ok(())
    }

    /// The library picks the generator by the number of fields, as Hudi does when none is named. Refuses a
    /// named one that differs from that for a table of `keys` record key and `partitions` partition fields.
    pub(crate) fn check_key_generator(
        &self,
        keys: usize,
        partitions: usize,
    ) -> Result<(), KrishivError> {
        let Some(class) = self.key_generator.as_deref() else {
            return Ok(());
        };
        let same = match class.strip_prefix(KEY_GENERATORS) {
            Some("SimpleKeyGenerator") => keys <= 1 && partitions == 1,
            Some("ComplexKeyGenerator") => keys > 1 || partitions > 1,
            Some("NonpartitionedKeyGenerator") => partitions == 0,
            _ => false,
        };
        if same {
            return Ok(());
        }
        Err(unsupported(format!(
            "the Hudi key generator {class} for {keys} record key and {partitions} partition fields"
        )))
    }

    /// Whether the write deletes the rows it is given.
    #[must_use]
    pub fn deletes(&self) -> bool {
        self.operation == Some(Operation::Delete)
    }

    /// What a write that adds rows does, on a table with record keys or without.
    pub(crate) fn operation_on(&self, keyed: bool) -> Operation {
        self.operation.unwrap_or(if keyed {
            Operation::Upsert
        } else {
            Operation::Insert
        })
    }
}

fn operation(value: &str) -> Result<Operation, KrishivError> {
    Ok(match value.to_ascii_lowercase().as_str() {
        "upsert" => Operation::Upsert,
        "insert" | "bulk_insert" => Operation::Insert,
        "insert_overwrite" => Operation::OverwritePartitions,
        "insert_overwrite_table" => Operation::Overwrite,
        "delete" => Operation::Delete,
        _ => return Err(unsupported(format!("the Hudi write operation {value}"))),
    })
}

fn names(value: &str) -> Vec<String> {
    let names = value.split(',').map(str::trim);
    names.filter(|n| !n.is_empty()).map(str::to_owned).collect()
}

fn flag(key: &str, value: &str) -> Result<bool, KrishivError> {
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid(key, value, "expected true or false")),
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<HudiWriteOptions, KrishivError> {
        let owned = |(k, v): &(&str, &str)| ((*k).to_owned(), (*v).to_owned());
        HudiWriteOptions::parse(&options.iter().map(owned).collect())
    }

    #[test]
    fn hudis_names_are_read() {
        let o = parse(&[
            ("Hoodie.Table.Name", "t"),
            ("hoodie.datasource.write.table.type", "merge_on_read"),
            ("hoodie.datasource.write.recordkey.field", "a, b"),
            ("hoodie.datasource.write.partitionpath.field", ""),
            ("hoodie.upsert.shuffle.parallelism", "2"),
            ("hoodie.datasource.hive_sync.enable", "false"),
            ("hoodie.parquet.compression.codec", "snappy"),
            ("path", "/t"),
        ])
        .unwrap();
        assert_eq!(o.table_name.as_deref(), Some("t"));
        assert_eq!(o.table_type, Some(TableTypeValue::MergeOnRead));
        assert_eq!(o.record_key, Some(vec!["a".to_owned(), "b".to_owned()]));
        assert_eq!(o.partitions, Some(Vec::new()));
        assert_eq!(o.passed.len(), 1);
        assert_eq!(o.operation_on(true), Operation::Upsert);
        assert_eq!(o.operation_on(false), Operation::Insert);
    }

    #[test]
    fn what_would_change_the_table_is_refused() {
        for option in [
            ("hoodie.table.cdc.enabled", "true"),
            ("hoodie.datasource.hive_sync.enable", "true"),
            (OPERATION, "delete_partition"),
            (KEY_GENERATOR, "org.apache.hudi.keygen.CustomKeyGenerator"),
            ("hoodie.write.table.version", "6"),
        ] {
            let e = parse(&[option]).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{e}"
            );
        }
        let e = parse(&[(HIVE_STYLE, "maybe")]).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue,
            "{e}"
        );
    }
}
