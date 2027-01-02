// SPDX-License-Identifier: Apache-2.0
//! A Lance table at one version, as the engine plans it.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{Field, SchemaRef};
use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, KrishivTimeTravelNotFound,
    MultipleTimeTravelSpec, UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::ScanPushdown;
use krishiv_exec::planner::TableProvider;
use krishiv_io::{IoContext, StoreRegistry};
use krishiv_optimizer::TableStats;
use lance_core::Error;
use lance_core::datatypes::Schema as LanceSchema;
use lance_file::version::ConcreteFileVersion;
use lance_table::io::commit::ConditionalPutCommitHandler;
use lance_table_runtime::fragment::FileFragment;
use lance_table_runtime::{Table, TableBuilder};
use url::Url;

use crate::error::{from_lance, internal};
use crate::keyed;
use crate::metadata::MetadataColumn;
use crate::scan::{LanceScan, ReadSchemas};
use crate::{ElsewhereCheck, LanceCaches, LanceSession};

/// Rows one scan unit reads.
const UNIT_ROWS: u64 = 262_144;

/// Fragments whose row count is read from their files at once, when the manifest lacks it.
pub(crate) const COUNTING: usize = 16;

/// Versions whose manifests are read at once to find the one a timestamp names.
const VERSIONS_PAGE: usize = 32;

/// Which version of a table to read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum LanceRef {
    /// The newest version of the main branch.
    #[default]
    Latest,
    /// This version of the main branch.
    Version(u64),
    /// The version a tag names.
    Tag(String),
    /// The newest version of a branch.
    Branch(String),
    /// The newest version of the main branch committed at or before this time, in microseconds
    /// since the epoch.
    Timestamp(i64),
}

impl LanceRef {
    /// What `VERSION AS OF 'text'` or `versionAsOf` names, as lance-spark reads it: a whole number
    /// is a version, also when a tag has that name; anything else is a tag.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for version 0, a number no version can have, and no
    /// text.
    pub fn from_version(text: &str) -> Result<Self, KrishivError> {
        let text = text.trim();
        if text.is_empty() {
            return Err(invalid("version", text, "expected a version or a tag"));
        }
        if text.bytes().all(|b| b.is_ascii_digit()) {
            return positive("version", text).map(Self::Version);
        }
        Ok(Self::Tag(text.to_owned()))
    }
}

/// The read options of a Lance table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LanceReadOptions {
    /// `version`, `tag` or `branch`; the caller sets it for SQL's `VERSION AS OF` and
    /// `TIMESTAMP AS OF`.
    pub at: LanceRef,
    /// `batch_size`: rows per batch. `krishiv.exec.batchSize` when absent.
    pub batch_size: Option<u32>,
}

impl LanceReadOptions {
    /// The options among `options`, whose keys match in any case. Others are left to the caller.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not valid or comes from a secret,
    /// `MULTIPLE_TIME_TRAVEL_SPEC` for more than one of `version`, `tag` and `branch`.
    pub fn parse(options: &BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        let mut read = Self::default();
        let mut refs = 0;
        for (key, value) in options {
            let key = key.to_ascii_lowercase();
            if !matches!(key.as_str(), "version" | "tag" | "branch" | "batch_size") {
                continue;
            }
            let Some(text) = value.as_plain() else {
                return Err(invalid(&key, "<redacted>", "it may not come from a secret"));
            };
            let named = || {
                if text.is_empty() {
                    Err(invalid(&key, text, "expected a name"))
                } else {
                    Ok(text.to_owned())
                }
            };
            match key.as_str() {
                "version" => read.at = LanceRef::Version(positive(&key, text)?),
                "tag" => read.at = LanceRef::Tag(named()?),
                "branch" => read.at = LanceRef::Branch(named()?),
                _ => {
                    read.batch_size = Some(positive(&key, text)?);
                    continue;
                }
            }
            refs += 1;
        }
        if refs > 1 {
            return Err(MultipleTimeTravelSpec {}.into());
        }
        Ok(read)
    }
}

/// `text` as a whole number above zero.
pub(crate) fn positive<N: std::str::FromStr + Default + PartialEq>(
    key: &str,
    text: &str,
) -> Result<N, KrishivError> {
    match text.trim().parse::<N>() {
        Ok(n) if n != N::default() => Ok(n),
        _ => Err(invalid(key, text, "expected a whole number greater than 0")),
    }
}

pub(crate) fn invalid(key: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{key}\""),
        format: "\"lance\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

/// Where a table is or will be, and what its folder is opened with: once to plan, once per scan
/// with the running query's I/O budget, and once per write.
#[derive(Clone)]
pub struct LanceLocation {
    ctx: IoContext,
    registry: Arc<StoreRegistry>,
    options: BTreeMap<String, OptionValue>,
    caches: LanceCaches,
    url: Url,
    elsewhere: ElsewhereCheck,
    /// The table's name in errors.
    pub(crate) name: String,
}

impl fmt::Debug for LanceLocation {
    /// Names no option: they can hold credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceLocation")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl LanceLocation {
    /// The folder `url`, which the caller has checked. `registry` and `options` resolve the stores
    /// and `elsewhere` allows other folders, as [`LanceSession::new`] describes.
    #[must_use]
    pub fn new(
        ctx: IoContext,
        registry: Arc<StoreRegistry>,
        options: BTreeMap<String, OptionValue>,
        caches: LanceCaches,
        url: Url,
        elsewhere: ElsewhereCheck,
    ) -> Self {
        let name = shown(&url);
        Self {
            ctx,
            registry,
            options,
            caches,
            url,
            elsewhere,
            name,
        }
    }

    /// The folder as Spark shows it, for errors.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn io(&self) -> &IoContext {
        &self.ctx
    }

    pub(crate) fn uri(&self) -> &str {
        self.url.as_str()
    }

    /// A Lance session with every request through `ctx`.
    pub(crate) fn session(&self, ctx: IoContext) -> Result<LanceSession, KrishivError> {
        LanceSession::new(
            ctx,
            Arc::clone(&self.registry),
            self.options.clone(),
            self.url.clone(),
            Arc::clone(&self.elsewhere),
            &self.caches,
        )
    }

    /// The table at `at`, every request through `ctx`.
    async fn open(&self, ctx: IoContext, at: &At<'_>) -> Result<Table, KrishivError> {
        let session = self.session(ctx)?.inner;
        let latest = || {
            TableBuilder::from_uri(self.url.as_str())
                .with_session(Arc::clone(&session))
                // Lance picks one by the URL's scheme and does not know every scheme we accept.
                .with_commit_handler(Arc::new(ConditionalPutCommitHandler))
        };
        let builder = latest();
        let builder = match *at {
            // A timestamp is resolved from the newest version, see `open_ref`.
            At::Ref(LanceRef::Latest | LanceRef::Timestamp(_)) => builder,
            At::Ref(LanceRef::Version(v)) => builder.with_version(*v),
            At::Ref(LanceRef::Tag(tag)) => builder.with_tag(tag),
            At::Ref(LanceRef::Branch(branch)) => builder.with_branch(branch, None),
            At::Pinned(Some(branch), v) => builder.with_branch(branch, Some(v)),
            At::Pinned(None, v) => builder.with_version(v),
        };
        let error = match builder.load().await {
            Ok(table) => return Ok(table),
            Err(error) => error,
        };
        // Lance says the same of a missing version as of a missing table.
        if matches!(error, Error::DatasetNotFound { .. })
            && !matches!(at, At::Ref(LanceRef::Latest))
            && latest().load().await.is_ok()
        {
            return Err(KrishivTimeTravelNotFound {
                message: format!("{} has no {at}", self.name),
            }
            .into());
        }
        Err(from_lance(&error, &self.name))
    }

    /// The table at `at`, a timestamp resolved to its version.
    pub(crate) async fn open_ref(&self, at: &LanceRef) -> Result<Table, KrishivError> {
        let table = self.open(self.ctx.clone(), &At::Ref(at)).await?;
        let LanceRef::Timestamp(micros) = *at else {
            return Ok(table);
        };
        let version = version_at(&table, micros)
            .await
            .map_err(|e| from_lance(&e, &self.name))?
            .ok_or_else(|| KrishivTimeTravelNotFound {
                message: format!("{} has no {}", self.name, At::Ref(at)),
            })?;
        if version == table.manifest().version {
            return Ok(table);
        }
        self.open(self.ctx.clone(), &At::Pinned(None, version))
            .await
    }
}

/// The newest version of `table` committed at or before `micros`, `None` before the first one.
/// Compared in whole microseconds, so a time copied from the table's history finds its version.
async fn version_at(table: &Table, micros: i64) -> lance_core::Result<Option<u64>> {
    let mut offset = 0;
    loop {
        let page = table
            .versions_with_options(offset, Some(VERSIONS_PAGE), true)
            .await?;
        if let Some(found) = page
            .iter()
            .find(|v| v.timestamp.timestamp_micros() <= micros)
        {
            return Ok(Some(found.version));
        }
        if page.len() < VERSIONS_PAGE {
            return Ok(None);
        }
        offset += VERSIONS_PAGE;
    }
}

/// The version to open: the user's words, or a version already resolved.
enum At<'a> {
    Ref(&'a LanceRef),
    Pinned(Option<&'a str>, u64),
}

impl fmt::Display for At<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            At::Ref(LanceRef::Latest) => f.write_str("version"),
            At::Ref(LanceRef::Version(v)) | At::Pinned(None, v) => write!(f, "version {v}"),
            At::Ref(LanceRef::Tag(tag)) => write!(f, "version for tag {tag}"),
            At::Ref(LanceRef::Branch(branch)) => write!(f, "version on branch {branch}"),
            At::Ref(LanceRef::Timestamp(micros)) => {
                write!(
                    f,
                    "version at or before {micros} microseconds since the epoch"
                )
            }
            At::Pinned(Some(branch), v) => write!(f, "version {v} on branch {branch}"),
        }
    }
}

/// Rows of one fragment that one driver reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScanUnit {
    /// The fragment's id.
    pub(crate) fragment: u64,
    /// Row positions in the fragment, deleted rows included.
    pub(crate) rows: Range<u64>,
    /// The rows' share of the fragment's files, in bytes, when the manifest has the file sizes.
    pub(crate) bytes: Option<u64>,
}

/// A Lance table at one version. Cheap to clone.
#[derive(Clone)]
pub struct LanceTable {
    pub(crate) inner: Arc<Inner>,
}

#[derive(Clone)]
pub(crate) struct Inner {
    pub(crate) opener: LanceLocation,
    /// The opened table when it is the newest version of the main branch: what writes start from.
    pub(crate) latest: Option<Arc<Table>>,
    branch: Option<String>,
    version: u64,
    /// When the version was committed: tells a table that was dropped and written again apart.
    timestamp_nanos: u128,
    /// The stored schema.
    pub(crate) stored: LanceSchema,
    schema: SchemaRef,
    pub(crate) units: Vec<ScanUnit>,
    rows: Option<u64>,
    pub(crate) batch_size: Option<u32>,
}

impl fmt::Debug for LanceTable {
    /// Names no option: they can hold credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceTable")
            .field("name", &self.inner.opener.name)
            .field("branch", &self.inner.branch)
            .field("version", &self.inner.version)
            .finish_non_exhaustive()
    }
}

impl LanceTable {
    /// Opens the table at `opener` and pins its version.
    ///
    /// # Errors
    /// `PATH_NOT_FOUND` when there is no table, `KRISHIV_TIME_TRAVEL_NOT_FOUND` when there is no
    /// such version, tag or branch, `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a column type or a
    /// file version we do not read, and any I/O error.
    pub async fn open(
        opener: LanceLocation,
        read: &LanceReadOptions,
    ) -> Result<Self, KrishivError> {
        let table = opener.open_ref(&read.at).await?;
        let manifest = table.manifest();
        if manifest.data_storage_format.lance_file_format() == ConcreteFileVersion::V1 {
            return Err(UnsupportedFeatureTableOperation {
                table_name: opener.name.clone(),
                operation: "reading Lance file format 0.1".to_owned(),
            }
            .into());
        }
        let stored = table.schema().clone();
        let schema = ReadSchemas::new(&stored, None, &opener.name)?.output;
        let fragments = table.get_fragments();
        let rows = fragments.iter().try_fold(0_u64, |sum, f| {
            let live = f.fast_logical_rows().ok()?;
            Some(sum.saturating_add(live as u64))
        });
        let units: Vec<Vec<ScanUnit>> = futures::stream::iter(fragments)
            .map(|f| async move { units_of(&f).await })
            .buffered(COUNTING)
            .try_collect()
            .await
            .map_err(|e| from_lance(&e, &opener.name))?;
        Ok(Self {
            inner: Arc::new(Inner {
                branch: manifest.branch.clone(),
                version: manifest.version,
                timestamp_nanos: manifest.timestamp_nanos,
                stored,
                schema,
                units: units.into_iter().flatten().collect(),
                rows,
                batch_size: read.batch_size,
                latest: matches!(read.at, LanceRef::Latest).then(|| Arc::new(table)),
                opener,
            }),
        })
    }

    /// The same version, read in batches of `batch_size` rows: two reads of one query share a
    /// version and may ask for different batches.
    #[must_use]
    pub fn with_batch_size(mut self, batch_size: Option<u32>) -> Self {
        if self.inner.batch_size != batch_size {
            Arc::make_mut(&mut self.inner).batch_size = batch_size;
        }
        self
    }

    /// The table's columns, as Spark sees them.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.inner.schema
    }

    /// The hidden columns its scan can read after those of [`Self::schema`]: `_rowid`, `_rowaddr`,
    /// `_fragid`, `_row_created_at_version` and `_row_last_updated_at_version`, without those
    /// whose name a column of the table has.
    #[must_use]
    pub fn hidden_columns(&self) -> Vec<Field> {
        let hidden = MetadataColumn::hidden_in(&self.inner.schema).into_iter();
        hidden.map(MetadataColumn::field).collect()
    }

    /// Whether `name`, in this case, is one of [`Self::hidden_columns`] of a table without a column
    /// of that name.
    #[must_use]
    pub fn names_hidden_column(name: &str) -> bool {
        MetadataColumn::ALL.iter().any(|m| m.name() == name)
    }

    /// The version that is read.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.inner.version
    }

    /// The branch that is read; `None` for the main branch.
    #[must_use]
    pub fn branch(&self) -> Option<&str> {
        self.inner.branch.as_deref()
    }

    /// Whether this version or one before it was made by a write with the idempotency key `key`.
    ///
    /// Reads the transaction of one version after the other, newest first, and ends at the first
    /// version that was cleaned up: a key is remembered no longer than the versions since its
    /// write are kept.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a table that was not opened at its newest version, and any I/O error.
    pub async fn has_idempotency_key(&self, key: &str) -> Result<bool, KrishivError> {
        let Some(table) = &self.inner.latest else {
            return Err(internal("an idempotency key looked up in an old version"));
        };
        let mut transactions = futures::stream::iter((1..=self.inner.version).rev())
            .map(|version| table.read_transaction_by_version(version))
            .buffered(COUNTING);
        while let Some(transaction) = transactions.next().await {
            let transaction = match transaction {
                Ok(transaction) => transaction,
                Err(Error::DatasetNotFound { .. } | Error::VersionNotFound { .. }) => break,
                Err(e) => return Err(from_lance(&e, &self.inner.opener.name)),
            };
            if transaction.is_some_and(|t| keyed::holds(t.transaction_properties.as_ref(), key)) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl Inner {
    /// The pinned version again, its reads charged to `budget`.
    pub(crate) async fn reopen(
        &self,
        budget: Option<&Arc<krishiv_io::ReadBudget>>,
    ) -> Result<Table, KrishivError> {
        let at = At::Pinned(self.branch.as_deref(), self.version);
        let table = self
            .opener
            .open(self.opener.ctx.charging(budget), &at)
            .await?;
        if table.manifest().timestamp_nanos != self.timestamp_nanos {
            return Err(KrishivTimeTravelNotFound {
                message: format!(
                    "version {} of {} was replaced after the query was planned",
                    self.version, self.opener.name
                ),
            }
            .into());
        }
        Ok(table)
    }
}

/// `fragment` in units of at most [`UNIT_ROWS`] rows.
pub(crate) async fn units_of(fragment: &FileFragment) -> lance_core::Result<Vec<ScanUnit>> {
    let rows = match fragment.fast_physical_rows() {
        Ok(rows) => rows,
        Err(_) => fragment.physical_rows().await?,
    } as u64;
    let metadata = fragment.metadata();
    let bytes = metadata.files.iter().try_fold(0_u64, |sum, file| {
        Some(sum.saturating_add(file.file_size_bytes.get()?.get()))
    });
    Ok(split(metadata.id, rows, bytes))
}

fn split(fragment: u64, rows: u64, bytes: Option<u64>) -> Vec<ScanUnit> {
    let mut units = Vec::new();
    let mut start = 0;
    while start < rows {
        let end = rows.min(start.saturating_add(UNIT_ROWS));
        let share = |b: u64| {
            let part = u128::from(b) * u128::from(end - start) / u128::from(rows);
            u64::try_from(part).unwrap_or(b)
        };
        units.push(ScanUnit {
            fragment,
            rows: start..end,
            bytes: bytes.map(share),
        });
        start = end;
    }
    units
}

impl TableProvider for LanceTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(LanceScan::new(
            Arc::clone(&self.inner),
            &self.inner.schema,
        )))
    }

    /// The live rows, when the manifest has every fragment's row and deletion counts.
    fn statistics(&self) -> Option<TableStats> {
        Some(TableStats {
            rows: self.inner.rows?,
            ..TableStats::default()
        })
    }

    fn scan_units(&self) -> Option<u64> {
        Some(self.inner.units.len() as u64)
    }

    fn pinned(&self) -> bool {
        true
    }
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

    fn parse(options: &[(&str, &str)]) -> Result<LanceReadOptions, KrishivError> {
        LanceReadOptions::parse(
            &options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
                .collect(),
        )
    }

    #[test]
    fn options_match_in_any_case_and_others_are_ignored() {
        let read = parse(&[("Version", "3"), ("BATCH_SIZE", "100"), ("path", "/t")]).unwrap();
        assert_eq!(read.at, LanceRef::Version(3));
        assert_eq!(read.batch_size, Some(100));
        assert_eq!(
            parse(&[("tag", "one")]).unwrap().at,
            LanceRef::Tag("one".to_owned())
        );
        assert_eq!(
            parse(&[("branch", "b2")]).unwrap().at,
            LanceRef::Branch("b2".to_owned())
        );
        assert_eq!(parse(&[]).unwrap(), LanceReadOptions::default());
    }

    #[test]
    fn bad_options_are_refused() {
        for (key, value) in [
            ("version", "0"),
            ("version", "-1"),
            ("version", "one"),
            ("batch_size", "0"),
            ("batch_size", "4294967296"),
            ("tag", ""),
        ] {
            assert_eq!(
                parse(&[(key, value)]).unwrap_err().error_class(),
                ErrorClass::KrishivInvalidFormatOptionValue,
                "{key}={value}"
            );
        }
        assert_eq!(
            parse(&[("version", "1"), ("tag", "one")])
                .unwrap_err()
                .error_class(),
            ErrorClass::MultipleTimeTravelSpec
        );
    }

    #[test]
    fn a_version_is_a_number_or_a_tag() {
        for (text, at) in [
            ("3", LanceRef::Version(3)),
            ("123", LanceRef::Version(123)),
            ("one", LanceRef::Tag("one".to_owned())),
            ("1.0", LanceRef::Tag("1.0".to_owned())),
        ] {
            assert_eq!(LanceRef::from_version(text).unwrap(), at);
        }
        for text in ["0", "", "99999999999999999999"] {
            assert_eq!(
                LanceRef::from_version(text).unwrap_err().error_class(),
                ErrorClass::KrishivInvalidFormatOptionValue,
                "{text}"
            );
        }
    }

    #[test]
    fn a_fragment_is_split_by_rows() {
        let units = split(7, UNIT_ROWS * 2 + 1, Some(UNIT_ROWS * 4 + 2));
        let rows: Vec<_> = units.iter().map(|u| u.rows.clone()).collect();
        assert_eq!(
            rows,
            [
                0..UNIT_ROWS,
                UNIT_ROWS..UNIT_ROWS * 2,
                UNIT_ROWS * 2..UNIT_ROWS * 2 + 1
            ]
        );
        assert_eq!(units[0].bytes, Some(UNIT_ROWS * 2));
        assert_eq!(units[2].bytes, Some(2));
        assert!(split(7, 0, None).is_empty());
    }

    #[test]
    fn paths_are_shown_as_spark_shows_them() {
        for (url, text) in [
            ("file:///a%20b/t/", "file:/a b/t"),
            ("file:///", "file:/"),
            ("s3://bucket/a%20b/", "s3://bucket/a%20b"),
        ] {
            assert_eq!(shown(&Url::parse(url).unwrap()), text);
        }
        assert_eq!(decoded("100%/%zz%41"), "100%/%zzA");
    }
}
