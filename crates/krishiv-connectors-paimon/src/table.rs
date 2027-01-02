// SPDX-License-Identifier: Apache-2.0
//! A Paimon table at one snapshot, as the engine plans it.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, KrishivTimeTravelNotFound,
    MultipleTimeTravelSpec, PathNotFound,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::ScanPushdown;
use krishiv_exec::planner::TableProvider;
use krishiv_io::{IoContext, StoreRegistry};
use krishiv_optimizer::TableStats;
use paimon::Error;
use paimon::catalog::Identifier;
use paimon::io::FileIO;
use paimon::spec::{CoreOptions, Predicate, Snapshot, TableSchema};
use paimon::table::{DataSplit, SchemaManager, Table};
use url::Url;

use crate::error::{from_paimon, unsupported};
use crate::incremental::{Between, BetweenOptions, Changes, Unit, millis, units};
use crate::scan::PaimonScan;
use crate::types::engine_schema;
use crate::{ElsewhereCheck, PaimonFiles};

/// The options that name a snapshot; a table is read at one of them at most.
const SELECTORS: [&str; 6] = [
    "scan.version",
    "scan.snapshot-id",
    "scan.tag-name",
    "scan.timestamp-millis",
    "scan.timestamp",
    "scan.watermark",
];

/// Which snapshot of a Paimon table to read, in Paimon's own option names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PaimonReadOptions {
    /// The option that names the snapshot and its value. The newest snapshot when absent.
    at: Option<(String, String)>,
    /// `branch`: the branch read. The main branch when absent.
    branch: Option<String>,
    /// `incremental-between*`: the changes read in place of a snapshot.
    between: Option<Between>,
}

impl PaimonReadOptions {
    /// The newest snapshot of `branch`.
    pub(crate) fn of_branch(branch: Option<String>) -> Self {
        Self {
            branch,
            ..Self::default()
        }
    }

    /// The options among `options`, whose keys match in any case. Others are left to the caller.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not valid or comes from a secret,
    /// `MULTIPLE_TIME_TRAVEL_SPEC` for more than one option that names a snapshot.
    pub fn parse(options: &BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        let mut read = Self::default();
        let mut between = BetweenOptions::default();
        for (key, value) in options {
            let key = key.to_ascii_lowercase();
            let selects = SELECTORS.contains(&key.as_str());
            let changes = BetweenOptions::takes(&key);
            if !selects && !changes && key != "branch" {
                continue;
            }
            let Some(text) = value.as_plain() else {
                return Err(invalid(&key, "<redacted>", "it may not come from a secret"));
            };
            if changes {
                between.set(&key, text);
                continue;
            }
            let text = text.trim();
            if text.is_empty() {
                return Err(invalid(&key, text, "expected a value"));
            }
            if !selects {
                read.branch = Some(text.to_owned());
                continue;
            }
            let whole = match key.as_str() {
                "scan.snapshot-id" => text.parse::<i64>().is_ok_and(|n| n > 0),
                "scan.timestamp-millis" | "scan.watermark" => text.parse::<i64>().is_ok(),
                _ => true,
            };
            if !whole {
                return Err(invalid(&key, text, "expected a whole number"));
            }
            // The library would read a text in the zone it finds itself, which may be another.
            let (key, text) = if key == "scan.timestamp" {
                let time = text.parse::<i64>().is_err().then(|| millis(text)).flatten();
                let time = time.ok_or_else(|| invalid(&key, text, "it is not a time"))?;
                ("scan.timestamp-millis".to_owned(), time.to_string())
            } else {
                (key, text.to_owned())
            };
            if read.at.replace((key, text)).is_some() {
                return Err(MultipleTimeTravelSpec {}.into());
            }
        }
        read.between = between.finish(read.at.is_some())?;
        Ok(read)
    }

    fn selectors(&self) -> HashMap<String, String> {
        let branch = self.branch.iter().map(|b| ("branch".to_owned(), b.clone()));
        self.at.iter().cloned().chain(branch).collect()
    }
}

pub(crate) fn invalid(key: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{key}\""),
        format: "\"paimon\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

/// What opens the table's files: once to plan, and once per scan with the running query's I/O
/// budget.
#[derive(Clone)]
pub(crate) struct Opener {
    ctx: IoContext,
    registry: Arc<StoreRegistry>,
    options: BTreeMap<String, OptionValue>,
    /// The table's folder as plain text, not percent-encoded.
    root: String,
    elsewhere: ElsewhereCheck,
    /// The table's name in errors.
    pub(crate) name: String,
}

impl Opener {
    pub(crate) fn new(
        ctx: IoContext,
        registry: Arc<StoreRegistry>,
        options: BTreeMap<String, OptionValue>,
        url: &Url,
        elsewhere: ElsewhereCheck,
    ) -> Self {
        Self {
            ctx,
            registry,
            options,
            root: root(url),
            elsewhere,
            name: shown(url),
        }
    }

    fn files(&self, ctx: IoContext) -> PaimonFiles {
        PaimonFiles::new(
            ctx,
            Arc::clone(&self.registry),
            self.options.clone(),
            self.root.clone(),
            Arc::clone(&self.elsewhere),
        )
    }

    fn table(&self, files: FileIO, schema: TableSchema) -> Table {
        // A table in a folder has no catalog name; the library shows this one in its errors.
        let identifier = Identifier::new("paimon", self.name.as_str());
        Table::new(files, identifier, self.root.clone(), schema, None)
    }

    pub(crate) fn error(&self, error: &Error) -> KrishivError {
        from_paimon(error, &self.name)
    }

    /// The table with the branch and selectors of `read`; its changes are not looked at, and
    /// without a selector no snapshot is pinned.
    pub(crate) async fn unpinned(&self, read: &PaimonReadOptions) -> Result<Table, KrishivError> {
        let files = self.files(self.ctx.clone()).file_io()?;
        let schema = SchemaManager::new(files.clone(), self.root.clone())
            .latest()
            .await
            .map_err(|e| self.error(&e))?
            .ok_or_else(|| PathNotFound {
                path: self.name.clone(),
            })?;
        let kind = CoreOptions::new(schema.options())
            .table_type()
            .map_err(|e| self.error(&e))?;
        if kind.requires_table_engine() {
            return Err(unsupported(
                &self.name,
                &format!("reading a Paimon table of type {kind:?}"),
            ));
        }
        self.table(files, schema.as_ref().clone())
            .copy_with_time_travel_strict(read.selectors())
            .await
            .map_err(|e| self.error(&e))
    }

    /// The table as `read` asks for it, at the snapshot that is current now, and the table that
    /// writes go to, as [`Inner::latest`] says.
    async fn open(&self, read: &PaimonReadOptions) -> Result<Opened, KrishivError> {
        let table = self.unpinned(read).await?;
        if let Some(between) = &read.between {
            let changes = between.resolve(&table, &self.name).await?;
            return Ok(Opened {
                table,
                latest: None,
                changes: Some(changes),
            });
        }
        let snapshot = table
            .resolve_read_snapshot()
            .await
            .map_err(|e| self.error(&e))?;
        let pinned = table.copy_with_pinned_snapshot(snapshot.as_ref());
        let latest = (read.at.is_none() && read.branch.is_none()).then_some(table);
        Ok(Opened {
            table: pinned,
            latest,
            changes: None,
        })
    }
}

/// A Paimon table at one snapshot. Cheap to clone.
#[derive(Clone)]
pub struct PaimonTable {
    pub(crate) inner: Arc<Inner>,
}

/// A table as the reader's options ask for it.
struct Opened {
    /// At its snapshot; at none when `changes` names the snapshots.
    table: Table,
    /// See [`Inner::latest`].
    latest: Option<Table>,
    changes: Option<Changes>,
}

pub(crate) struct Inner {
    pub(crate) opener: Opener,
    /// The table at its snapshot.
    pub(crate) table: Table,
    /// The table without a snapshot, for writes. `None` when the reader chose a snapshot or branch.
    pub(crate) latest: Option<Table>,
    /// The snapshot read, the last one of an incremental read.
    snapshot: Option<Snapshot>,
    /// What an incremental read reads.
    changes: Option<Changes>,
    schema: SchemaRef,
    /// Units without a filter: the most drivers that can have work.
    pub(crate) splits: usize,
    rows: Option<u64>,
}

impl fmt::Debug for PaimonTable {
    /// Names no option: they can hold credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PaimonTable")
            .field("name", &self.inner.opener.name)
            .field("branch", &self.branch())
            .field("snapshot", &self.snapshot_id())
            .finish_non_exhaustive()
    }
}

impl PaimonTable {
    /// Opens the table in the folder `url`, which the caller has checked, and pins its snapshot.
    /// `registry` and `options` resolve the stores and `elsewhere` allows other folders, as
    /// [`PaimonFiles::new`] describes.
    ///
    /// # Errors
    /// `PATH_NOT_FOUND` when there is no table, `KRISHIV_TIME_TRAVEL_NOT_FOUND` when there is no
    /// such snapshot, tag or branch, `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a column type or a
    /// table type we do not read, and any I/O error.
    pub async fn open(
        ctx: IoContext,
        registry: Arc<StoreRegistry>,
        options: BTreeMap<String, OptionValue>,
        url: &Url,
        elsewhere: ElsewhereCheck,
        read: &PaimonReadOptions,
    ) -> Result<Self, KrishivError> {
        let opener = Opener::new(ctx, registry, options, url, elsewhere);
        let opened = opener.open(read).await?;
        let Opened {
            table,
            latest,
            changes,
        } = opened;
        let schema = engine_schema(table.schema().fields(), &opener.name)?;
        let (splits, rows) = if let Some(changes) = &changes {
            let units = units(&table, changes, None, &opener.name).await?;
            (units.len(), None)
        } else {
            let splits = plan(&table, None).await.map_err(|e| opener.error(&e))?;
            let rows = splits.iter().try_fold(0_u64, |sum, split| {
                let rows = u64::try_from(split.merged_row_count()?).ok()?;
                Some(sum.saturating_add(rows))
            });
            (splits.len(), rows)
        };
        let snapshot = match &changes {
            Some(changes) => changes.end(),
            None => table.travel_snapshot(),
        };
        Ok(Self {
            inner: Arc::new(Inner {
                snapshot: snapshot.cloned(),
                changes,
                schema,
                splits,
                rows,
                table,
                latest,
                opener,
            }),
        })
    }

    /// The table's columns, as Spark sees them.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.inner.schema
    }

    /// The snapshot that is read; `None` for a table nothing was written to.
    #[must_use]
    pub fn snapshot_id(&self) -> Option<i64> {
        self.inner.snapshot.as_ref().map(Snapshot::id)
    }

    /// The branch that is read; `main` unless an option names another.
    #[must_use]
    pub fn branch(&self) -> &str {
        self.inner.table.branch()
    }
}

/// The splits of `table`'s snapshot that `filter` does not rule out.
pub(crate) async fn plan(
    table: &Table,
    filter: Option<Predicate>,
) -> paimon::Result<Vec<DataSplit>> {
    let mut read = table.new_read_builder();
    if let Some(filter) = filter {
        read.with_filter(filter);
    }
    Ok(read.new_scan().plan().await?.into_splits())
}

/// Whether a tag of `table` names `snapshot`.
async fn tagged(table: &Table, snapshot: &Snapshot) -> paimon::Result<bool> {
    let tags = table.tag_manager();
    for name in tags.list_all_names().await? {
        if tags.get(&name).await?.as_ref() == Some(snapshot) {
            return Ok(true);
        }
    }
    Ok(false)
}

impl Inner {
    /// What the drivers read of `table`, as `reopen` gave it, less what `filter` rules out.
    pub(crate) async fn units(
        &self,
        table: &Table,
        filter: Option<Predicate>,
    ) -> Result<Vec<Unit>, KrishivError> {
        if let Some(changes) = &self.changes {
            return units(table, changes, filter, &self.opener.name).await;
        }
        let splits = plan(table, filter).await;
        let splits = splits.map_err(|e| self.opener.error(&e))?;
        Ok(splits.into_iter().map(Unit::Rows).collect())
    }

    /// The pinned snapshot again, its reads charged to `budget`.
    pub(crate) async fn reopen(
        &self,
        budget: Option<&Arc<krishiv_io::ReadBudget>>,
    ) -> Result<(Table, PaimonFiles), KrishivError> {
        let files = self.opener.files(self.opener.ctx.charging(budget));
        let schema = self.table.schema().clone();
        let table = self
            .opener
            .table(files.file_io()?, schema.clone())
            .copy_with_resolved_schema(schema, self.table.branch())
            .map_err(|e| self.opener.error(&e))?;
        if let Some(planned) = &self.snapshot {
            // A table that was dropped and written again has other files under the same number.
            let now = table.snapshot_manager().get_snapshot(planned.id()).await;
            let same = match now {
                Ok(now) => now == *planned,
                // The snapshot may have expired: a tag keeps its files.
                Err(e) => tagged(&table, planned)
                    .await
                    .map_err(|e| self.opener.error(&e))?
                    .then_some(true)
                    .ok_or_else(|| self.opener.error(&e))?,
            };
            if !same {
                return Err(KrishivTimeTravelNotFound {
                    message: format!(
                        "snapshot {} of {} was replaced after the query was planned",
                        planned.id(),
                        self.opener.name
                    ),
                }
                .into());
            }
        }
        // Changes are read from several snapshots, which `units` names.
        let table = match self.changes {
            Some(_) => table,
            None => table.copy_with_pinned_snapshot(self.snapshot.as_ref()),
        };
        Ok((table, files))
    }
}

impl TableProvider for PaimonTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(PaimonScan::new(
            Arc::clone(&self.inner),
            Arc::clone(&self.inner.schema),
        )))
    }

    /// The live rows, when no split needs a merge to count them.
    fn statistics(&self) -> Option<TableStats> {
        Some(TableStats {
            rows: self.inner.rows?,
            ..TableStats::default()
        })
    }

    fn scan_units(&self) -> Option<u64> {
        Some(self.inner.splits as u64)
    }

    fn pinned(&self) -> bool {
        true
    }
}

/// The table's folder as [`PaimonFiles::new`] takes it.
fn root(url: &Url) -> String {
    if url.scheme() == "file" {
        return shown(url);
    }
    decoded(url.as_str().trim_end_matches('/'))
}

/// The table's folder as Spark shows a path: `file:/dir` for a local one, decoded, without the
/// trailing `/`.
fn shown(url: &Url) -> String {
    if url.scheme() == "file" && url.host_str().is_none_or(str::is_empty) {
        let path = decoded(url.path());
        let path = path.trim_end_matches('/');
        return format!("file:{}", if path.is_empty() { "/" } else { path });
    }
    url.as_str().trim_end_matches('/').to_owned()
}

/// `text` with its `%XX` escapes decoded; any other `%` stays.
fn decoded(text: &str) -> String {
    let hex = |b: Option<&u8>| b.and_then(|b| char::from(*b).to_digit(16));
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        let pair = (hex(bytes.get(i + 1)), hex(bytes.get(i + 2)));
        if let (b'%', (Some(high), Some(low))) = (byte, pair) {
            out.push(u8::try_from(high * 16 + low).unwrap_or(b'%'));
            i += 3;
        } else {
            out.push(byte);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<PaimonReadOptions, KrishivError> {
        PaimonReadOptions::parse(
            &options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
                .collect(),
        )
    }

    #[test]
    fn options_match_in_any_case_and_others_are_ignored() {
        let read = parse(&[("Scan.Snapshot-Id", "3"), ("branch", "b"), ("path", "/t")]).unwrap();
        assert_eq!(
            read.at,
            Some(("scan.snapshot-id".to_owned(), "3".to_owned()))
        );
        assert_eq!(read.branch.as_deref(), Some("b"));
        assert_eq!(parse(&[]).unwrap(), PaimonReadOptions::default());
    }

    #[test]
    fn bad_options_are_refused() {
        for (key, value) in [
            ("scan.snapshot-id", "0"),
            ("scan.snapshot-id", "one"),
            ("scan.timestamp-millis", "2026-01-01"),
            ("scan.tag-name", " "),
            ("branch", ""),
        ] {
            assert_eq!(
                parse(&[(key, value)]).unwrap_err().error_class(),
                ErrorClass::KrishivInvalidFormatOptionValue,
                "{key}={value}"
            );
        }
        assert_eq!(
            parse(&[("scan.version", "1"), ("scan.tag-name", "one")])
                .unwrap_err()
                .error_class(),
            ErrorClass::MultipleTimeTravelSpec
        );
    }

    #[test]
    fn paths_are_plain_text_for_the_files_and_as_spark_shows_them_in_errors() {
        for (url, text, plain) in [
            ("file:///a%20b/t/", "file:/a b/t", "file:/a b/t"),
            ("s3://bucket/a%20b/", "s3://bucket/a%20b", "s3://bucket/a b"),
        ] {
            let url = Url::parse(url).unwrap();
            assert_eq!(
                (shown(&url), root(&url)),
                (text.to_owned(), plain.to_owned())
            );
        }
        assert_eq!(decoded("100%/%zz%41"), "100%/%zzA");
    }
}
