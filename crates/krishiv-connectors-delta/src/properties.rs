// SPDX-License-Identifier: Apache-2.0
//! The `delta.` table properties a create or replace takes, as delta-spark 4.4.1's
//! `DeltaConfigs.validateConfigurations` checks them: keys match without regard to case and are
//! stored in delta-spark's spelling, and a key delta-spark does not know is
//! `DELTA_UNKNOWN_CONFIGURATION`.
//!
//! Left as written, for the checks after this one: `delta.constraints.*`, `delta.feature.*` and
//! `delta.universalFormat.config.*`. The kernel's create refuses most of the known keys it does
//! not implement. The three `delta.autoOptimize` ones only ask writers for a file layout and
//! change no protocol, so Krishiv stores them itself ([`with_stored`]) as delta-spark does.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, MapArray, RecordBatch, StringArray, StructArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType as ArrowType};
use delta_kernel::{KernelError, KernelResult};
use krishiv_common::error::{
    DeltaUnknownConfiguration, KrishivError, KrishivInvalidFormatOptionValue,
};

const PREFIX: &str = "delta.";

/// The keys under `delta.` this module does not check, in lower case.
const UNCHECKED: &[&str] = &["constraints.", "feature.", "universalformat.config."];

/// The property delta-spark compares with `true` and `false`; the other two are parsed with
/// Scala's `toBoolean`.
const AUTO_COMPACT: &str = "autoOptimize.autoCompact";

/// The known keys Krishiv stores and the kernel's create refuses.
const STORED: &[&str] = &["autoOptimize", AUTO_COMPACT, "autoOptimize.optimizeWrite"];

/// The keys delta-spark 4.4.1 knows (`DeltaConfigs`' entries), without `delta.`.
const KNOWN: &[&str] = &[
    "appendOnly",
    "autoOptimize",
    AUTO_COMPACT,
    "autoOptimize.optimizeWrite",
    "castIcebergTimeType",
    "checkpoint.writeStatsAsJson",
    "checkpoint.writeStatsAsStruct",
    "checkpointInterval",
    "checkpointPolicy",
    "checkpointRetentionDuration",
    "columnMapping.maxColumnId",
    "columnMapping.mode",
    "compatibility.symlinkFormatManifest.enabled",
    "coordinatedCommits.commitCoordinator-preview",
    "coordinatedCommits.commitCoordinatorConf-preview",
    "coordinatedCommits.tableConf-preview",
    "dataSkippingNumIndexedCols",
    "dataSkippingStatsColumns",
    "dataSkippingStringPrefixLength",
    "deletedFileRetentionDuration",
    "dropFeatureTruncateHistory.retentionDuration",
    "enableChangeDataCapture",
    "enableChangeDataFeed",
    "enableDeletionVectors",
    "enableExpiredLogCleanup",
    "enableFullRetentionRollback",
    "enableIcebergCompatV1",
    "enableIcebergCompatV2",
    "enableIcebergCompatV3",
    "enableInCommitTimestamps",
    "enableMaterializePartitionColumnsFeature",
    "enableRowTracking",
    "enableTypeWidening",
    "enableVariantShredding",
    "ignoreIcebergBucketPartition",
    "ignoreProtocolDefaults",
    "inCommitTimestampEnablementTimestamp",
    "inCommitTimestampEnablementVersion",
    "isolationLevel",
    "logRetentionDuration",
    "minReaderVersion",
    "minWriterVersion",
    "parquet.format.version",
    "randomizeFilePrefixes",
    "randomPrefixLength",
    "redirectReaderWriter-preview",
    "redirectWriterOnly-preview",
    "requireCheckpointProtectionBeforeVersion",
    "rowTrackingSuspended",
    "sampleRetentionDuration",
    "setTransactionRetentionDuration",
    "universalFormat.enabledFormats",
    "universalFormat.iceberg.atomicConversion.supported",
    "writePartitionColumnsToParquet",
];

/// `properties` with every known `delta.` key in delta-spark's spelling.
///
/// # Errors
/// `DELTA_UNKNOWN_CONFIGURATION` for a `delta.` key delta-spark does not know;
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a `delta.autoOptimize` property that is not a
/// boolean (delta-spark's `IllegalArgumentException` has no error class).
pub(crate) fn canonical(
    properties: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    let mut out = BTreeMap::new();
    for (key, value) in properties {
        let lower = key.to_ascii_lowercase();
        let Some(rest) = lower.strip_prefix(PREFIX) else {
            out.insert(key, value);
            continue;
        };
        if UNCHECKED.iter().any(|p| rest.starts_with(p)) {
            out.insert(key, value);
            continue;
        }
        let Some(known) = KNOWN.iter().find(|k| k.eq_ignore_ascii_case(rest)) else {
            return Err(DeltaUnknownConfiguration {
                config: key,
                disable_check_config: "spark.databricks.delta.allowArbitraryProperties.enabled"
                    .to_owned(),
            }
            .into());
        };
        let key = format!("{PREFIX}{known}");
        if STORED.contains(known) {
            check_boolean(&key, &value, *known == AUTO_COMPACT)?;
        }
        out.insert(key, value);
    }
    Ok(out)
}

fn check_boolean(key: &str, value: &str, listed: bool) -> Result<(), KrishivError> {
    if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
        return Ok(());
    }
    Err(KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{key}\""),
        format: "\"delta\"".to_owned(),
        reason: if listed {
            "needs to be one of: true,false".to_owned()
        } else {
            format!("For input string: \"{value}\"")
        },
    }
    .into())
}

fn is_stored(key: &str) -> bool {
    key.strip_prefix(PREFIX)
        .is_some_and(|k| STORED.contains(&k))
}

/// The [`canonical`] properties the kernel's create is given.
pub(crate) fn for_kernel(properties: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let given = properties.iter().filter(|(k, _)| !is_stored(k));
    given.map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// The [`canonical`] properties [`for_kernel`] leaves out, which [`with_stored`] writes.
pub(crate) fn stored(properties: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let held = properties.iter().filter(|(k, _)| is_stored(k));
    held.map(|(k, v)| (k.clone(), v.clone())).collect()
}

#[expect(clippy::needless_pass_by_value, reason = "used as a map_err function")]
fn arrow(e: ArrowError) -> KernelError {
    KernelError::generic(format!("a metaData action's configuration: {e}"))
}

/// The one-row `metaData` action `batch` with `stored` added to its `configuration`.
///
/// # Errors
/// A batch that is not one `metaData` struct with a `configuration` map of strings.
pub(crate) fn with_stored(
    batch: &RecordBatch,
    stored: &BTreeMap<String, String>,
) -> KernelResult<RecordBatch> {
    let bad = || KernelError::internal_error("a metaData action without a configuration map");
    let meta = batch.column(0).as_struct_opt().ok_or_else(bad)?;
    let (fields, mut columns, nulls) = meta.clone().into_parts();
    let at = fields
        .iter()
        .position(|f| f.name() == "configuration")
        .ok_or_else(bad)?;
    let ArrowType::Map(entries_field, sorted) = fields[at].data_type() else {
        return Err(bad());
    };
    let ArrowType::Struct(entry_fields) = entries_field.data_type() else {
        return Err(bad());
    };
    let map = columns[at].as_map_opt().ok_or_else(bad)?;
    if map.len() != 1 {
        return Err(bad());
    }
    // Declared before `all`, which borrows its strings.
    let given = map.is_valid(0).then(|| map.value(0));
    let mut all: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    if let Some(entries) = &given {
        let keys = entries.column(0).as_string_opt::<i32>().ok_or_else(bad)?;
        let values = entries.column(1).as_string_opt::<i32>().ok_or_else(bad)?;
        all.extend(keys.iter().flatten().zip(values.iter()));
    }
    all.extend(stored.iter().map(|(k, v)| (k.as_str(), Some(v.as_str()))));
    let entries = StructArray::try_new(
        entry_fields.clone(),
        vec![
            Arc::new(StringArray::from_iter_values(all.keys())) as ArrayRef,
            Arc::new(all.values().copied().collect::<StringArray>()) as ArrayRef,
        ],
        None,
    )
    .map_err(arrow)?;
    columns[at] = Arc::new(
        MapArray::try_new(
            Arc::clone(entries_field),
            OffsetBuffer::from_lengths([all.len()]),
            entries,
            None,
            *sorted,
        )
        .map_err(arrow)?,
    );
    let meta = StructArray::try_new(fields, columns, nulls).map_err(arrow)?;
    RecordBatch::try_new(batch.schema(), vec![Arc::new(meta) as ArrayRef]).map_err(arrow)
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        let pairs = pairs.iter();
        pairs
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn known_keys_take_delta_sparks_spelling() {
        let given = map(&[
            ("DELTA.APPENDONLY", "true"),
            ("delta.autooptimize.AUTOCOMPACT", "True"),
            ("Delta.Constraints.c", "a > 0"),
            ("delta.feature.allowColumnDefaults", "supported"),
            ("Other.Key", "x"),
        ]);
        let out = canonical(given).unwrap();
        let expected = map(&[
            ("delta.appendOnly", "true"),
            ("delta.autoOptimize.autoCompact", "True"),
            ("Delta.Constraints.c", "a > 0"),
            ("delta.feature.allowColumnDefaults", "supported"),
            ("Other.Key", "x"),
        ]);
        assert_eq!(out, expected);
        assert_eq!(
            stored(&out),
            map(&[("delta.autoOptimize.autoCompact", "True")])
        );
        assert_eq!(for_kernel(&out).len(), 4);
    }

    #[test]
    fn an_unknown_key_is_refused_as_written() {
        let given = map(&[("delta.nope", "1"), ("delta.Also", "2"), ("nope", "3")]);
        let e = canonical(given).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::DeltaUnknownConfiguration);
        assert!(e.to_string().contains("delta.Also"), "{e}");
    }

    #[test]
    fn auto_optimize_values_are_booleans() {
        for (key, reason) in [
            (
                "delta.autoOptimize.autoCompact",
                "needs to be one of: true,false",
            ),
            (
                "delta.autoOptimize.optimizeWrite",
                "For input string: \"maybe\"",
            ),
        ] {
            let e = canonical(map(&[(key, "maybe")])).unwrap_err();
            assert!(e.to_string().contains(reason), "{e}");
        }
    }
}
