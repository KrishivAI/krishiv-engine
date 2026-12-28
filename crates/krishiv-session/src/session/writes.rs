// SPDX-License-Identifier: Apache-2.0
//! Helpers of table and file writes: partition overwrite, the commit log, file counts and committed files.

use super::*;

/// Whether the write overwrites dynamically: the `partitionOverwriteMode`
/// write option (any case), else `spark.sql.sources.partitionOverwriteMode`,
/// is `DYNAMIC`.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for an option value other than
/// `STATIC` or `DYNAMIC`.
pub(crate) fn partition_overwrite_is_dynamic(
    config: &Config,
    options: &BTreeMap<String, OptionValue>,
) -> Result<bool, KrishivError> {
    let from_option = options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("partitionOverwriteMode"));
    if let Some((key, value)) = from_option {
        let text = value.as_plain().unwrap_or("<secret>");
        return match text.to_ascii_uppercase().as_str() {
            "DYNAMIC" => Ok(true),
            "STATIC" => Ok(false),
            _ => Err(krishiv_common::error::KrishivInvalidFormatOptionValue {
                value: format!("'{text}'"),
                option: format!("\"{key}\""),
                format: "\"partitioned write\"".to_owned(),
                reason: "expected STATIC or DYNAMIC".to_owned(),
            }
            .into()),
        };
    }
    Ok(config
        .get(&PARTITION_OVERWRITE_MODE)
        .and_then(ConfigValue::as_str)
        == Some("DYNAMIC"))
}

/// The write's `krishiv.write.idempotencyKey` (E34): the write option, else the session setting.
///
/// # Errors
/// `INVALID_CONF_VALUE` for an empty key.
pub(crate) fn write_idempotency_key(
    config: &Config,
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
) -> Result<Option<String>, KrishivError> {
    use krishiv_common::secret::OptionValue;
    let name = krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION;
    let key = options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| match v {
            OptionValue::Plain(s) => Ok(s.clone()),
            _ => Err(krishiv_common::error::KrishivInvalidConfigValue {
                key: name.to_owned(),
                value: String::new(),
                reason: "an idempotency key must be a plain option value, not a secret".to_owned(),
            }),
        })
        .transpose()?
        .or_else(|| {
            config
                .get(&krishiv_common::config::WRITE_IDEMPOTENCY_KEY)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned)
        });
    match key {
        Some(k) if k.is_empty() => Err(krishiv_common::error::KrishivInvalidConfigValue {
            key: name.to_owned(),
            value: k,
            reason: "an idempotency key must not be empty".to_owned(),
        }
        .into()),
        k => Ok(k),
    }
}

/// The refusal of an idempotency key on a write that goes through no commit log.
#[cold]
#[inline(never)]
pub(super) fn unlogged_key(display: &str) -> KrishivError {
    krishiv_common::error::KrishivUnsupportedFeature {
        feature: format!(
            "krishiv.write.idempotencyKey on a directory without a commit log ({display}); set krishiv.sql.files.commitProtocol"
        ),
    }
    .into()
}

/// Whether the directory's commit log already holds this write's idempotency key: the retry of a keyed
/// write then writes nothing, whatever the save mode says about a directory that exists (an
/// `ErrorIfExists` retry must not fail, an overwrite must not delete what the first try wrote).
///
/// # Errors
/// An invalid key, or the log's read errors.
pub(crate) async fn key_already_committed(
    config: &Config,
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
    io: &krishiv_io::IoContext,
    store: &StoreId,
    at: &krishiv_exec::files::LocatedPath,
) -> Result<bool, KrishivError> {
    let Some(key) = write_idempotency_key(config, options)? else {
        return Ok(false);
    };
    let log = krishiv_io::commit_log::CommitLog::new(
        io,
        store.clone(),
        at.path.clone(),
        at.display.clone(),
    );
    Ok(log.exists().await? && log.key_version(&key).await?.is_some())
}

/// `krishiv.sql.files.commitProtocol`, upper-cased.
fn commit_protocol(config: &Config) -> Option<String> {
    config
        .get(&krishiv_common::config::FILES_COMMIT_PROTOCOL)
        .and_then(ConfigValue::as_str)
        .map(str::to_ascii_uppercase)
}

/// Refuses a write key before anything is touched when the directory cannot be logged: the
/// commit log is what records a key, and `DirectoryWrite::begin` deletes a single file at the path
/// when an overwrite replaces it (a directory's files are deleted only at commit).
/// For `overwrite` and `append` the store is probed for put-if-absent now (once per store, cached in
/// `probes`, as [`logged_or_plain`] reads it later). `errorifexists` and `ignore` are not probed here:
/// the probe leaves the directory behind, and they test whether it exists; they are refused early only
/// for `commitProtocol=NONE` or a store already known to lack put-if-absent.
///
/// # Errors
/// An invalid key; `KRISHIV_UNSUPPORTED_FEATURE` for a directory that cannot be logged; the log's and
/// the probe's errors.
#[expect(clippy::too_many_arguments, reason = "the pieces of one write's setup")]
pub(super) async fn refuse_unlogged_key_early(
    config: &Config,
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
    probes: &Mutex<HashMap<String, bool>>,
    io: &krishiv_io::IoContext,
    store: &StoreId,
    at: &krishiv_exec::files::LocatedPath,
    job: &str,
    mode: krishiv_io::SaveMode,
) -> Result<(), KrishivError> {
    if write_idempotency_key(config, options)?.is_none() {
        return Ok(());
    }
    let probe = matches!(
        mode,
        krishiv_io::SaveMode::Append | krishiv_io::SaveMode::Overwrite
    );
    let none = commit_protocol(config).as_deref() == Some("NONE");
    let known_unsupported = probes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(at.store.key())
        == Some(&false);
    if (probe || none || known_unsupported)
        && !Box::pin(uses_commit_log(config, probes, io, store, at, job)).await?
    {
        return Err(unlogged_key(&at.display));
    }
    Ok(())
}

/// What [`refuse_unlogged_key_early`] decides for a write to a directory that does not exist yet
/// (`errorifexists`), from the configuration and the store's cached probe alone: no I/O, so an
/// overwrite can ask it before it drops the table it replaces.
///
/// Only a store already probed is known to lack put-if-absent; for one not probed yet the refusal
/// still comes after the drop. Not reachable while managed tables live in the local warehouse.
///
/// # Errors
/// An invalid key; `KRISHIV_UNSUPPORTED_FEATURE` for a key on `commitProtocol=NONE` or on a store
/// known to lack put-if-absent.
pub(crate) fn refuse_unkeyable_fresh_write(
    config: &Config,
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
    probes: &Mutex<HashMap<String, bool>>,
    at: &krishiv_exec::files::LocatedPath,
) -> Result<(), KrishivError> {
    if write_idempotency_key(config, options)?.is_none() {
        return Ok(());
    }
    let known_unsupported = probes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(at.store.key())
        == Some(&false);
    if commit_protocol(config).as_deref() == Some("NONE") || known_unsupported {
        return Err(unlogged_key(&at.display));
    }
    Ok(())
}

/// `write`, through the commit log when the directory uses one (with the write's idempotency key,
/// E34), else as it is.
///
/// # Errors
/// The probe's and the log's errors; an idempotency key on a directory without a log.
#[expect(clippy::too_many_arguments, reason = "the pieces of one write's setup")]
pub(super) async fn logged_or_plain(
    write: krishiv_io::DirectoryWrite,
    config: &Config,
    probes: &Mutex<HashMap<String, bool>>,
    io: &krishiv_io::IoContext,
    store: &StoreId,
    at: &krishiv_exec::files::LocatedPath,
    job: &str,
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
) -> Result<krishiv_io::DirectoryWrite, KrishivError> {
    let key = write_idempotency_key(config, options)?;
    if Box::pin(uses_commit_log(config, probes, io, store, at, job)).await? {
        // Boxed: the statement futures are on the recursion of nested scripts.
        Ok(Box::pin(write.logged(io)).await?.with_idempotency_key(key))
    } else if key.is_some() {
        // Only the commit log records a key: a plain directory write would append twice.
        Err(unlogged_key(&at.display))
    } else {
        Ok(write)
    }
}

/// Whether this write goes through the commit log:
/// `krishiv.sql.files.commitProtocol` `LOG`, or `AUTO` where the store
/// creates objects only if absent (probed once per write; a store that
/// fails the probe falls back to the plain commit with a warning).
pub(super) async fn uses_commit_log(
    config: &Config,
    probes: &Mutex<HashMap<String, bool>>,
    io: &krishiv_io::IoContext,
    store: &StoreId,
    at: &krishiv_exec::files::LocatedPath,
    job: &str,
) -> Result<bool, KrishivError> {
    let protocol = commit_protocol(config);
    let log = krishiv_io::commit_log::CommitLog::new(
        io,
        store.clone(),
        at.path.clone(),
        at.display.clone(),
    );
    // A directory that already has a log stays logged whatever the setting says: readers apply the
    // log, so a write that skipped it would succeed and stay invisible.
    if log.exists().await? {
        return Ok(true);
    }
    // A partition directory (`name=value`) below a logged root cannot be committed on its own: the
    // root's readers would never see its files, and a log of its own would shadow the root's. The
    // write goes through the root. The ancestors are probed through the store as the path names
    // it (`at.store`), not the one anchored at the target, which cannot see above it; the root
    // may be the store's own root (an empty path).
    let mut parts: Vec<object_store::path::PathPart<'_>> = at.path.parts().collect();
    while parts.last().is_some_and(|name| {
        name.as_ref()
            .split_once('=')
            .is_some_and(|(k, _)| !k.is_empty())
    }) {
        parts.pop();
        let parent = krishiv_io::commit_log::CommitLog::new(
            io,
            at.store.clone(),
            object_store::path::Path::from_iter(parts.iter().cloned()),
            at.display.clone(),
        );
        if parent.exists().await? {
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: format!(
                    "a write into a partition directory below a directory with a commit log ({}): write through the directory that has the log",
                    at.display
                ),
            }
            .into());
        }
    }
    if protocol.as_deref() == Some("NONE") {
        return Ok(false);
    }
    let known = probes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(at.store.key())
        .copied();
    let supported = match known {
        Some(supported) => supported,
        None => {
            let supported = log.supports_put_if_absent(job).await?;
            probes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(at.store.key().to_owned(), supported);
            supported
        }
    };
    if !supported {
        if protocol.as_deref() == Some("LOG") {
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: format!(
                    "the commit log on a store without put-if-absent ({})",
                    at.display
                ),
            }
            .into());
        }
        tracing::warn!(
            path = %at.display,
            "the store does not create objects only if absent: writing without the commit log"
        );
    }
    Ok(supported)
}

/// The `maxRecordsPerFile` write option (`FILE_SOURCE_OPTIONS`), case insensitive, else
/// `spark.sql.files.maxRecordsPerFile`; 0 (unlimited) when neither is set. Spark reads a long and limits only above 0,
/// so a negative value means unlimited too (Spark 4.0.0 run: -1 and 0 both write one file).
pub(super) fn max_records_per_file(
    options: &BTreeMap<String, OptionValue>,
    format: &str,
    config: &krishiv_common::config::Config,
) -> Result<u64, KrishivError> {
    let Some((key, value)) = options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("maxRecordsPerFile"))
    else {
        // `Config::set` refused a value that is not a long.
        let conf = crate::conf::get(config, crate::conf::MAX_RECORDS_PER_FILE_CONF);
        return Ok(conf
            .and_then(|v| v.trim().parse::<i64>().ok())
            .and_then(|v| u64::try_from(v).ok())
            .unwrap_or(0));
    };
    let Some(raw) = value.as_plain() else {
        return Err(krishiv_common::error::KrishivInvalidFormatOptionValue {
            value: "<secret>".to_owned(),
            option: format!("\"{key}\""),
            format: format!("\"{format}\""),
            reason: "a secret is not allowed here".to_owned(),
        }
        .into());
    };
    let parsed = raw.trim().parse::<i64>().map_err(|_| -> KrishivError {
        krishiv_common::error::KrishivInvalidFormatOptionValue {
            value: format!("'{raw}'"),
            option: format!("\"{key}\""),
            format: format!("\"{format}\""),
            reason: "expected an integer in -9223372036854775808..=9223372036854775807".to_owned(),
        }
        .into()
    })?;
    Ok(u64::try_from(parsed).unwrap_or(0))
}

/// A write directory that could not be opened, as the path-based store
/// reports it: `TASK_WRITE_FAILED` with the OS reason as its cause (PY-075).
#[cfg(unix)]
pub(super) fn anchor_failed(at: &krishiv_exec::files::LocatedPath, reason: &str) -> KrishivError {
    KrishivError::from(krishiv_common::error::TaskWriteFailed {
        path: at.display.clone(),
    })
    .with_cause(KrishivError::from(krishiv_common::error::InternalError {
        message: reason.to_owned(),
    }))
}

/// Removes a write's private store registration when the write is over.
pub(super) struct StoreRegistration {
    pub(super) io: Arc<IoScheduler>,
    pub(super) id: StoreId,
}

impl Drop for StoreRegistration {
    fn drop(&mut self) {
        self.io.unregister_store(&self.id);
    }
}

/// The commit's files from the write plan's result rows (one per file:
/// `path`, `size`, `rows`).
pub(super) fn committed_files(
    batches: &[RecordBatch],
) -> Result<Vec<krishiv_io::WrittenFileInfo>, KrishivError> {
    use arrow_array::Int64Array;
    use arrow_array::StringViewArray;
    use krishiv_io::{FileStatistics, Precision};
    let mut out = Vec::new();
    for batch in batches {
        if batch.num_columns() != 3 {
            return Err(internal(
                "a write result without path, size and rows".to_owned(),
            ));
        }
        let path = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| internal("a write result whose path is not a string".to_owned()))?;
        let size = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| internal("a write result whose size is not an integer".to_owned()))?;
        let rows = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| internal("a write result whose rows are not an integer".to_owned()))?;
        for i in 0..batch.num_rows() {
            let size = u64::try_from(size.value(i))
                .map_err(|_| internal(format!("a written file of {} bytes", size.value(i))))?;
            let rows = u64::try_from(rows.value(i))
                .map_err(|_| internal(format!("a written file of {} rows", rows.value(i))))?;
            out.push(krishiv_io::WrittenFileInfo {
                // As the writer made it (`Path::parse`: the escaped directory names stay as text), so it names
                // the key a listing returns; `Path::from` would encode the `%` of `%2F` a second time.
                path: object_store::path::Path::parse(path.value(i))
                    .map_err(|e| internal(format!("a written file with an invalid path ({e})")))?,
                size,
                rows,
                statistics: FileStatistics::with_rows(Precision::Exact(rows)),
            });
        }
    }
    Ok(out)
}

/// The `partitionBy` columns as `(index, name)` pairs in `partitionBy`
/// order.
///
/// # Errors
/// `COLUMN_ALREADY_EXISTS` for a repeated name (checked first);
/// `PARTITION_COLUMN_NOT_FOUND_IN_SCHEMA` for a name the schema has no
/// column for.
pub(super) fn resolve_partitions(
    schema: &SchemaRef,
    partition_by: &[String],
    case_sensitive: bool,
) -> Result<Vec<(usize, String)>, KrishivError> {
    // Spark rejects a repeated partition column before it looks any up
    // (`PartitioningUtils.validatePartitionColumn`); distinct names then
    // match distinct columns.
    check_column_name_duplication(partition_by.iter().map(String::as_str), case_sensitive)?;
    let mut out = Vec::new();
    for name in partition_by {
        let mut matches = schema.fields().iter().enumerate().filter(|(_, f)| {
            if case_sensitive {
                f.name() == name
            } else {
                f.name().eq_ignore_ascii_case(name)
            }
        });
        let Some((index, field)) = matches.next() else {
            return Err(PartitionColumnNotFoundInSchema {
                column: format!("`{}`", name.replace('`', "``")),
                schema: schema_simple_string(schema),
            }
            .into());
        };
        if matches.next().is_some() {
            return Err(internal(format!(
                "partition column `{name}` matches several columns"
            )));
        }
        // Checked here so that nothing is started for a column type that
        // has no partition path text.
        krishiv_io::check_partition_column(field.name(), field.data_type())?;
        out.push((index, field.name().clone()));
    }
    Ok(out)
}

/// The indices of the columns `names` name in `schema` (a `sortBy` column of a bucketed write), matched as the
/// session's case sensitivity says.
///
/// # Errors
/// `PARTITION_COLUMN_NOT_FOUND_IN_SCHEMA`-style `UNRESOLVED_COLUMN` is not needed here: the names were checked when
/// the table was created, so a missing one is `INTERNAL_ERROR`.
pub(super) fn resolve_columns(
    schema: &SchemaRef,
    names: &[String],
    case_sensitive: bool,
) -> Result<Vec<usize>, KrishivError> {
    names
        .iter()
        .map(|name| {
            schema
                .fields()
                .iter()
                .position(|f| {
                    if case_sensitive {
                        f.name() == name
                    } else {
                        f.name().eq_ignore_ascii_case(name)
                    }
                })
                .ok_or_else(|| internal(format!("sort column `{name}` is not in the written rows")))
        })
        .collect()
}

/// `schema` as Spark prints one (`struct<id:int,...>`).
pub(super) fn schema_simple_string(schema: &SchemaRef) -> String {
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| {
            let ty = DataType::from_arrow(f.data_type())
                .map(|t| t.simple_string())
                .unwrap_or_else(|_| f.data_type().to_string());
            format!("{}:{ty}", f.name())
        })
        .collect();
    format!("struct<{}>", fields.join(","))
}

/// Whether an Arrow type is or contains a map (which the bucket hash cannot take).
pub(crate) fn arrow_type_has_map(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Map(..) => true,
        T::List(f) | T::LargeList(f) | T::FixedSizeList(f, _) => arrow_type_has_map(f.data_type()),
        T::Struct(fs) => fs.iter().any(|f| arrow_type_has_map(f.data_type())),
        _ => false,
    }
}

/// Whether the write's sort can order a column of this type (the rule of the sort operator,
/// `orderable` in `operators/sort/keys.rs`: a struct or array of sortable parts can, a map cannot).
pub(crate) fn sortable_type(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Dictionary(_, values) => {
            !matches!(**values, T::Float32 | T::Float64) && sortable_type(values)
        }
        T::Struct(fields) => fields.iter().all(|f| sortable_type(f.data_type())),
        T::List(f) | T::LargeList(f) => sortable_type(f.data_type()),
        T::Float16
        | T::Interval(
            arrow_schema::IntervalUnit::DayTime | arrow_schema::IntervalUnit::MonthDayNano,
        )
        | T::ListView(_)
        | T::LargeListView(_)
        | T::FixedSizeList(..)
        | T::Map(..)
        | T::Union(..)
        | T::RunEndEncoded(..) => false,
        _ => true,
    }
}

/// The class name Spark's `_LEGACY_ERROR_TEMP_1159` prints for a provider (observed on Spark 4.3.0:
/// `ParquetDataSourceV2`, `JsonDataSourceV2`); a provider without a known class prints as written.
pub(crate) fn datasource_class(provider: &str) -> String {
    match provider.to_ascii_lowercase().as_str() {
        "parquet" => "ParquetDataSourceV2".to_owned(),
        "json" => "JsonDataSourceV2".to_owned(),
        "csv" => "CSVDataSourceV2".to_owned(),
        "orc" => "OrcDataSourceV2".to_owned(),
        "text" => "TextDataSourceV2".to_owned(),
        "avro" => "AvroFileFormat".to_owned(),
        "delta" => "DeltaDataSource".to_owned(),
        _ => provider.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use crate::Session;
    use futures::executor::block_on;

    /// A key on an overwrite of a single file, on a store that reports no put-if-absent (the probe cache
    /// says so), is refused before `begin` deletes the file.
    #[test]
    fn a_key_is_refused_before_an_overwrite_deletes_on_a_store_without_put_if_absent() {
        let tmp = tempfile::tempdir().unwrap();
        let s = Session::new().unwrap();
        let frame = || block_on(s.sql("SELECT 1 AS id")).unwrap();
        let plain = tmp.path().join("plain");
        let other = tmp.path().join("other");
        std::fs::write(&plain, b"x").unwrap();
        // A write that fills the probe cache, then the store is marked as lacking put-if-absent.
        block_on(
            frame()
                .write()
                .mode("overwrite")
                .parquet(other.to_str().unwrap()),
        )
        .unwrap();
        for v in s.state.commit_log_probes.lock().unwrap().values_mut() {
            *v = false;
        }
        let r = block_on(
            frame()
                .write()
                .mode("overwrite")
                .option("krishiv.write.idempotencyKey", "k")
                .parquet(plain.to_str().unwrap()),
        );
        assert!(r.unwrap_err().message().contains("commit log"));
        assert_eq!(
            std::fs::read(&plain).ok().as_deref(),
            Some(&b"x"[..]),
            "the overwrite deleted the file before the refusal"
        );
    }
}
