// SPDX-License-Identifier: Apache-2.0
//! The file scans a declared catalog's table opens when its catalog names a location and a format
//! (Unity Catalog, design `0.4-unity.md` §2; the Hive metastore and AWS Glue, design
//! `0.4-hms-glue.md` §2): a Delta table through `krishiv-connectors-delta`, or Parquet and ORC
//! files as a [`FileTable`].
//!
//! A partitioned table of a metastore (design `0.4-hive-tables.md`) is read from the locations the
//! metastore lists, never from the directories under the table: a directory it does not list is
//! not read, and a file's partition values are the metastore's, not its path's.
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them (or a vended read's paths, which the caller put there). A catalog-managed Delta
//! table is refused by the connector's feature gate. `source` names the catalog kind in a refusal
//! ("Unity Catalog", "the Hive metastore", ...).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::config::Config;
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::engine::pool::LogPool;
use krishiv_connectors_delta::engine::{DeltaEngine, DeltaLimits};
use krishiv_connectors_delta::table::{DeltaTable, OpenOptions};
use krishiv_exec::CancellationToken;
use krishiv_exec::files::{FileReads, KnownPartitions, native_path};
use krishiv_exec::partition_values::{text_partition_values, typed_partition_values};
use krishiv_exec::planner::{FileTable, TableProvider};
use krishiv_io::io::{FileRef, StoreId};
use krishiv_io::partition::DEFAULT_PARTITION;
use krishiv_io::{
    FileConstants, FileFormat, FormatOptions, FormatRegistry, HiveTextFormat, HiveTextPartition,
    HiveTextPartitions, ScalarValue,
};
use krishiv_plan::analyzer::TableColumn;
use krishiv_session::catalog_registry::ScanInputs;
use krishiv_types::DataType;
use url::Url;

use super::text_table;
use crate::partition::CatalogPartition;

/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on `relation`.
pub(super) fn refused(relation: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: relation.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

/// The Delta table at `location`, at its latest version. When the query was analyzed with
/// `columns` (the catalog's), a log with others is refused; `None` when its columns come from the
/// log itself. Returns the table and its log's schema.
pub(super) async fn open_delta(
    relation: &str,
    location: &str,
    columns: Option<&[TableColumn]>,
    source: &str,
    inputs: ScanInputs,
) -> Result<(Arc<dyn TableProvider>, SchemaRef), KrishivError> {
    let at = inputs.paths.locate(location)?;
    // The messages name the table only: a catalog's location stays out of the user's error.
    let bad_root = || refused(relation, "reading the Delta table at its storage location");
    let root = if at.display.starts_with("file:") {
        Url::from_directory_path(native_path(&at.display)).map_err(|()| bad_root())?
    } else {
        let text = format!("{}/", at.display.trim_end_matches('/'));
        Url::parse(&text).map_err(|_| bad_root())?
    };
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|_| unsupported("reading a Delta table outside an async runtime"))?;
    // A dropped open ends its kernel calls; a finished one leaves the token alone.
    let cancel = CancelOnDrop::new();
    let engine = DeltaEngine::new(
        inputs.io,
        at.store,
        root,
        handle,
        DeltaLimits::from_config(&inputs.config),
        Arc::clone(&cancel.token),
        LogPool::process(&inputs.config),
    )?;
    let options = OpenOptions {
        name: Some(relation.to_owned()),
        ..OpenOptions::default()
    };
    let table = DeltaTable::open_with(engine, options, &inputs.config).await?;
    cancel.disarm();
    if columns.is_some_and(|c| !same_columns(c, &table.schema())) {
        return Err(refused(
            relation,
            &format!(
                "reading a Delta table whose columns in the log differ from the ones in {source}"
            ),
        ));
    }
    let schema = table.schema();
    Ok((Arc::new(table), schema))
}

/// Whether `log` has exactly `columns`, by name and type (nullability aside: a catalog's columns
/// are nullable).
pub(super) fn same_columns(columns: &[TableColumn], log: &SchemaRef) -> bool {
    log.fields().len() == columns.len()
        && columns.iter().zip(log.fields()).all(|(c, f)| {
            c.name == *f.name() && DataType::from_arrow_field(f).is_ok_and(|t| t == c.data_type)
        })
}

/// How files are read.
#[derive(Debug, Clone, Copy)]
pub(super) struct FilesAs<'a> {
    /// The format's name in the registry (`parquet`, `orc`, `hive_text`).
    pub(super) name: &'a str,
    /// The options of a Hive text table.
    pub(super) text: Option<&'a BTreeMap<String, String>>,
}

/// The files of `format` directly under `location`, read with `columns`.
pub(super) async fn open_files(
    format: &FilesAs<'_>,
    relation: &str,
    location: &str,
    columns: &[TableColumn],
    inputs: ScanInputs,
) -> Result<Arc<dyn TableProvider>, KrishivError> {
    let (table, _) = files_under(format, None, relation, &[location], columns, inputs).await?;
    Ok(Arc::new(table))
}

/// The files of `format` directly under the location of each of `partitions`, read with `columns`,
/// the last of which are `partition_columns` and take the partition's values. `texts` are the options of
/// each partition of a Hive text table.
pub(super) async fn open_partitions(
    format: &FilesAs<'_>,
    relation: &str,
    columns: &[TableColumn],
    partition_columns: &[String],
    partitions: &[CatalogPartition],
    texts: Option<&[BTreeMap<String, String>]>,
    inputs: ScanInputs,
) -> Result<Arc<dyn TableProvider>, KrishivError> {
    let keys = partition_keys(relation, columns, partition_columns)?;
    let spelled: Vec<&[String]> = partitions.iter().map(|p| p.values.as_slice()).collect();
    let (values, reads) = match texts {
        None => (
            typed_partition_values(keys, &spelled, &inputs.config)?,
            Vec::new(),
        ),
        Some(texts) => {
            let mut parsed = ParsedTexts::default();
            let (mut values, mut reads) = (Vec::new(), Vec::new());
            for (v, text) in text_partition_values(keys, &spelled, &inputs.config)?
                .into_iter()
                .zip(texts)
            {
                values.push(v.values);
                reads.push(match v.error {
                    Some(e) => HiveTextPartition::Fails(e),
                    None => HiveTextPartition::Options(parsed.options(text, &inputs.config)?),
                });
            }
            (values, reads)
        }
    };
    let mut reads = reads.into_iter();
    let mut by_partition = texts.map(|_| HiveTextPartitions::new());
    let mut by_directory: HashMap<(StoreId, String), Vec<ScalarValue>> =
        HashMap::with_capacity(partitions.len());
    for (partition, values) in partitions.iter().zip(values) {
        let at = inputs.paths.locate(&partition.location)?;
        if let (Some(all), Some(read)) = (&mut by_partition, reads.next()) {
            all.insert(at.store.clone(), at.path.to_string(), read);
        }
        if by_directory
            .insert((at.store, at.path.to_string()), values)
            .is_some()
        {
            return Err(refused(
                relation,
                "reading a table with two partitions at one storage location",
            ));
        }
    }
    let locations: Vec<&str> = partitions.iter().map(|p| p.location.as_str()).collect();
    let reader = by_partition.map(|p| Arc::new(p) as Arc<dyn FileFormat>);
    let (table, files) = files_under(format, reader, relation, &locations, columns, inputs).await?;
    let mut constants = FileConstants::new();
    for file in files {
        let path = file.path.to_string();
        let directory = path.rsplit_once('/').map_or("", |(d, _)| d).to_owned();
        // A partition whose location is a file, not a directory.
        let Some(values) = by_directory.get(&(file.store.clone(), directory)) else {
            return Err(refused(
                relation,
                "reading a partition whose storage location is not a directory",
            ));
        };
        // Spark filters a text table's default partition as NULL, and shows its text.
        if texts.is_some() && values.iter().any(is_default) {
            let filtered = values.iter().map(|v| match is_default(v) {
                true => ScalarValue::Null,
                false => v.clone(),
            });
            constants.filter_as(file.store.clone(), file.path.clone(), filtered.collect());
        }
        constants.insert(file.store, file.path, values.clone());
    }
    let fields = keys
        .iter()
        .map(|c| Arc::new(c.data_type.to_arrow_field(c.name.clone(), c.nullable)))
        .collect();
    Ok(Arc::new(
        table.with_file_constants(fields, Arc::new(constants)),
    ))
}

/// Whether the partition value `v` is the text of the default partition.
fn is_default(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Utf8(s) => s == DEFAULT_PARTITION,
        ScalarValue::Binary(b) => b == DEFAULT_PARTITION.as_bytes(),
        _ => false,
    }
}

/// The parsed options of a table's text partitions, nearly always the same few.
#[derive(Default)]
struct ParsedTexts<'a>(HashMap<&'a BTreeMap<String, String>, Arc<FormatOptions>>);

impl<'a> ParsedTexts<'a> {
    fn options(
        &mut self,
        text: &'a BTreeMap<String, String>,
        config: &Config,
    ) -> Result<Arc<FormatOptions>, KrishivError> {
        if let Some(o) = self.0.get(text) {
            return Ok(Arc::clone(o));
        }
        let (options, _) = HiveTextFormat
            .options()
            .parse(&option_values(text), config)?;
        let options = Arc::new(options);
        self.0.insert(text, Arc::clone(&options));
        Ok(options)
    }
}

fn option_values(text: &BTreeMap<String, String>) -> BTreeMap<String, OptionValue> {
    text.iter()
        .map(|(k, v)| (k.clone(), OptionValue::Plain(v.clone())))
        .collect()
}

/// The columns named by `partition_columns`, which must be the last ones of `columns`, in order.
/// Names are compared without case: the metastore lower-cases its keys, and Spark's schema of a
/// data source table keeps the case.
fn partition_keys<'a>(
    relation: &str,
    columns: &'a [TableColumn],
    partition_columns: &[String],
) -> Result<&'a [TableColumn], KrishivError> {
    columns
        .len()
        .checked_sub(partition_columns.len())
        .and_then(|at| columns.get(at..))
        .filter(|keys| {
            keys.iter()
                .zip(partition_columns)
                .all(|(c, p)| c.name.to_lowercase() == p.to_lowercase())
        })
        .ok_or_else(|| {
            refused(
                relation,
                "reading a table whose partition columns are not its last columns",
            )
        })
}

/// The table over the files of `format` directly under `locations`, and those files. `reader` reads them in
/// place of the registry's `format`.
async fn files_under(
    format: &FilesAs<'_>,
    reader: Option<Arc<dyn FileFormat>>,
    relation: &str,
    locations: &[&str],
    columns: &[TableColumn],
    inputs: ScanInputs,
) -> Result<(FileTable, Vec<FileRef>), KrishivError> {
    // The catalog names directories, never patterns.
    if locations
        .iter()
        .any(|l| l.contains(['*', '?', '[', ']', '{', '}']))
    {
        return Err(refused(
            relation,
            "reading a storage location with glob characters",
        ));
    }
    let paths: Vec<OptionValue> = locations
        .iter()
        .map(|l| OptionValue::Plain((*l).to_owned()))
        .collect();
    let schema = match format.text {
        Some(_) => text_table::schema(relation, columns)?,
        None => arrow_schema_of(columns),
    };
    let options = format.text.map(option_values).unwrap_or_default();
    let reads = FileReads::new(
        inputs.io.clone(),
        Arc::new(FormatRegistry::with_hive_text()),
        Arc::clone(&inputs.paths),
        Arc::clone(&inputs.config),
    );
    let listing = reads
        .listing_known(
            format.name,
            &paths,
            &options,
            Arc::clone(&schema),
            &KnownPartitions::default(),
        )
        .await?;
    let files = listing.files.to_vec();
    let table = FileTable::open(
        reader.unwrap_or_else(|| Arc::clone(&listing.format)),
        inputs.io,
        schema,
        files.clone(),
        listing.options.clone(),
        &inputs.config,
        inputs.worker_slots,
    )
    .await?
    .with_path_roots(listing.path_roots.clone());
    Ok((table, files))
}

fn arrow_schema_of(columns: &[TableColumn]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
            .collect::<Vec<_>>(),
    ))
}

pub(super) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// A cancellation fired when the holder is dropped before [`Self::disarm`].
struct CancelOnDrop {
    token: Arc<CancellationToken>,
    armed: bool,
}

impl CancelOnDrop {
    fn new() -> Self {
        Self {
            token: Arc::new(CancellationToken::new()),
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.token.cancel();
        }
    }
}
