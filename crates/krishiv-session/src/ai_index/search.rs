// SPDX-License-Identifier: Apache-2.0
//! The read side of an AI index: before a query with a `vector_search` is planned, the index of the
//! searched column is opened (its manifest, its files table and its centroids), matched with the
//! data files of the version the query reads, and given to the planner through the query's catalog.
//! While the query runs, [`Cursor`] reads the inverted lists nearest to the query vector.
//!
//! An index only makes a search faster, so one that cannot be used (missing, of a newer format,
//! damaged, of another column, removed by a refresh in the meantime) means an exact search, with a
//! log line. Only failures of the query itself (memory, cancellation, the catalog) fail it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type, Int64Type};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{DataFileIdentity, DataFiles, TableProviderResolver, searched_column};
use krishiv_exec::{CandidateCursor, RowAt, VectorIndex, VectorMetric};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{
    ByteRange, ColumnPath, FieldMapping, FileFormat as _, FileRef, FormatOptions, IoContext,
    RowSelection, ScanOptions, ScanRequest, ScanStream, VersionToken,
};
use krishiv_kernels::pq::ProductQuantizer;
use krishiv_kernels::vector::{cosine_similarity, inner_product, l2_distance};
use krishiv_memory::Reservation;
use krishiv_plan::{LogicalPlan, PlanNode, ReadSource, Scan};

use super::build::Unregister;
use super::manifest::{Folder, Loaded, Manifest, Pointer, Pq, StoredFile};
use super::options::{Kind, Metric};
use super::pq::{Codes, code_schema, codebook_schema};
use super::property::{Held, On, Op};
use super::show::has_no_index;
use crate::catalog_decl::CatalogStorage;
use crate::session::{QueryEnv, Session};
#[cfg(feature = "delta")]
use crate::store::CatalogStore as _;

/// Why an index cannot be used, or the failure of the query.
pub(super) enum Refused {
    /// The search is exact.
    Unusable(String),
    /// The query fails.
    Failed(KrishivError),
}

impl From<krishiv_memory::MemoryError> for Refused {
    fn from(error: krishiv_memory::MemoryError) -> Self {
        // An index only speeds a search up: with no room for it the search is exact. An abort of
        // the query is still its failure.
        match error {
            krishiv_memory::MemoryError::Exhausted { .. } => Self::Unusable(error.to_string()),
            _ => Self::Failed(error.into()),
        }
    }
}

impl From<KrishivError> for Refused {
    fn from(error: KrishivError) -> Self {
        if is_unreadable(&error) || has_no_index(&error) {
            Self::Unusable(error.to_string())
        } else {
            Self::Failed(error)
        }
    }
}

pub(super) type Opened<T> = std::result::Result<T, Refused>;

pub(super) fn unusable(reason: impl Into<String>) -> Refused {
    Refused::Unusable(reason.into())
}

/// Whether a file of the index is gone, changed or cannot be read: a refresh removes the files of
/// the build before it, also under a running query, and a store may refuse a request.
pub(super) fn is_unreadable(error: &KrishivError) -> bool {
    matches!(
        error.error_class(),
        ErrorClass::FailedReadFileFileNotExist
            | ErrorClass::FailedReadFileNoHint
            | ErrorClass::FailedReadFileCannotReadFileFooter
            | ErrorClass::KrishivObjectStoreRequestFailed
            | ErrorClass::KrishivFileChangedDuringRead
    )
}

/// Where one inverted list lies.
#[derive(Debug, Clone)]
struct List {
    /// Place in [`Opening::list_files`].
    file: usize,
    /// Its rows in that file.
    rows: Range<u64>,
}

/// The parts of [`Opening`] read from the index's files; empty when they give no lists.
#[derive(Default)]
struct Lists {
    dimension: usize,
    files: Vec<FileRef>,
    places: Vec<Option<u32>>,
    centroids: Vec<f32>,
    lists: Vec<List>,
    list_files: Vec<FileRef>,
    codes: Option<Codes>,
    rows: u64,
}

/// An index opened for one query.
struct Opening {
    name: String,
    metric: VectorMetric,
    dimension: usize,
    /// The files of the query's version whose rows the index knows.
    files: Vec<FileRef>,
    /// The place in `files` of each file id of the index; `None` for one the version does not
    /// have, or has with rows the index may miss.
    places: Vec<Option<u32>>,
    /// The centroids, one after the other.
    centroids: Vec<f32>,
    lists: Vec<List>,
    list_files: Vec<FileRef>,
    /// The codes of an `ivf_pq` index: a search reads them, not the vectors.
    codes: Option<Codes>,
    rows: u64,
    io: IoContext,
    // Dropped in this order: the memory goes back before its consumer does.
    _held: Reservation,
    _registered: Unregister,
}

/// The index as the planner and the search loop see it.
struct Index(Arc<Opening>);

impl fmt::Debug for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Index")
            .field("name", &self.0.name)
            .field("metric", &self.0.metric)
            .field("lists", &self.0.lists.len())
            .field("files", &self.0.files.len())
            .finish_non_exhaustive()
    }
}

impl VectorIndex for Index {
    fn name(&self) -> &str {
        &self.0.name
    }

    fn metric(&self) -> VectorMetric {
        self.0.metric
    }

    fn files(&self) -> &[FileRef] {
        &self.0.files
    }

    fn lists(&self) -> usize {
        self.0.lists.len()
    }

    fn rows(&self) -> u64 {
        self.0.rows
    }

    fn estimated(&self) -> bool {
        self.0.codes.is_some()
    }

    fn cursor(
        &self,
        query: &[f32],
        memory: Reservation,
    ) -> krishiv_exec::Result<Box<dyn CandidateCursor>> {
        // Another length than the index's: the exact search raises the error of the vector
        // functions if a visible row differs, and answers if none does.
        let mut usable = query.len() == self.0.dimension;
        let mut scored = query.to_vec();
        if usable && self.0.codes.is_some() {
            // Codes estimate nothing for a query without a direction or with a NaN.
            match Codes::query(self.0.metric, query) {
                Some(query) => scored = query,
                None => usable = false,
            }
        }
        let order = if usable {
            self.0.nearest(query)
        } else {
            Vec::new()
        };
        Ok(Box::new(Cursor {
            index: Arc::clone(&self.0),
            query: scored,
            order,
            read: 0,
            usable,
            memory,
        }))
    }
}

/// `row`'s score against `query`, as the vector functions compute it; `None` for a row without one.
fn score(metric: VectorMetric, query: &[f32], row: &[f32]) -> Option<f64> {
    let score = match metric {
        VectorMetric::L2 => l2_distance(query, row),
        VectorMetric::InnerProduct => inner_product(query, row),
        VectorMetric::Cosine => cosine_similarity(query, row)?,
        _ => return None,
    };
    (!score.is_nan()).then(|| f64::from(score))
}

impl Opening {
    /// The lists that hold rows, the one with the best centroid first.
    fn nearest(&self, query: &[f32]) -> Vec<usize> {
        let mut ranked: Vec<(f64, usize)> = self
            .centroids
            .chunks_exact(self.dimension)
            .zip(&self.lists)
            .enumerate()
            .filter(|(_, (_, list))| !list.rows.is_empty())
            .map(|(at, (centroid, _))| {
                // Lower is nearer; a centroid without a score comes last.
                let rank = match score(self.metric, query, centroid) {
                    Some(s) if self.metric == VectorMetric::L2 => s,
                    Some(s) => -s,
                    None => f64::INFINITY,
                };
                (rank, at)
            })
            .collect();
        ranked.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        ranked.into_iter().map(|(_, at)| at).collect()
    }
}

/// Reads an index's lists, nearest first.
struct Cursor {
    index: Arc<Opening>,
    /// What rows are scored against.
    query: Vec<f32>,
    /// The lists to read, nearest first.
    order: Vec<usize>,
    /// How many of them were read.
    read: usize,
    usable: bool,
    memory: Reservation,
}

impl CandidateCursor for Cursor {
    fn next(&mut self, lists: usize) -> BoxFuture<'_, krishiv_exec::Result<Option<Vec<RowAt>>>> {
        Box::pin(async move {
            if !self.usable {
                return Ok(None);
            }
            let found = self.next_lists(lists).await;
            // The caller charges the rows it is given.
            self.memory.shrink(self.memory.size());
            match found {
                Err(error) if is_unreadable(&error) => {
                    self.usable = false;
                    tracing::warn!(
                        index = %self.index.name,
                        %error,
                        "an AI index could not be read; the search is exact"
                    );
                    Ok(None)
                }
                found => found,
            }
        })
    }
}

impl Cursor {
    async fn next_lists(&mut self, lists: usize) -> krishiv_exec::Result<Option<Vec<RowAt>>> {
        let index = Arc::clone(&self.index);
        let end = self.read.saturating_add(lists).min(self.order.len());
        if self.read >= end {
            return Ok(None);
        }
        // One scan for each file, so its footer is read once.
        let mut by_file: BTreeMap<usize, Vec<Range<u64>>> = BTreeMap::new();
        for &at in self.order.get(self.read..end).unwrap_or_default() {
            if let Some(list) = index.lists.get(at) {
                by_file
                    .entry(list.file)
                    .or_default()
                    .push(list.rows.clone());
            }
        }
        let (schema, columns, files): (_, &[&str], _) = match &index.codes {
            Some(codes) => (
                code_schema(),
                &["list_id", "file", "pos", "code"],
                &codes.files,
            ),
            None => (
                list_schema(index.dimension),
                &["file", "pos", "vector"],
                &index.list_files,
            ),
        };
        let mut found = Vec::new();
        for (file, rows) in by_file {
            let Some(file) = files.get(file) else {
                continue;
            };
            let mut request = request(&schema, columns);
            request.selection = Some(RowSelection::from_ranges(rows));
            let mut stream = open(&index.io, file, &request, self.memory.split(0)).await?;
            while let Some(batch) = stream.next_batch().await? {
                let needed = batch.num_rows().saturating_mul(size_of::<RowAt>());
                // What `estimates` holds beside the batch: a copy of the codes and the scores.
                let scratch = index.codes.as_ref().map_or(0, |codes| {
                    let row = codes.product.code_len() + size_of::<f32>() + size_of::<f64>();
                    batch.num_rows().saturating_mul(row)
                });
                self.memory.grow(needed.saturating_add(scratch)).await?;
                let read = match &index.codes {
                    Some(codes) => index.estimates(codes, &self.query, &batch, &mut found),
                    None => index.candidates(&self.query, &batch, &mut found),
                };
                self.memory.shrink(scratch);
                if read.is_none() {
                    // Not the columns this version writes: read as a damaged file.
                    self.usable = false;
                    tracing::warn!(
                        index = %index.name,
                        "an AI index's list file is damaged; the search is exact"
                    );
                    return Ok(None);
                }
            }
        }
        self.read = end;
        Ok(Some(found))
    }
}

impl Opening {
    /// Adds the scored rows of `batch` that the query's version still has; `None` when the batch
    /// is not one of a list file.
    fn candidates(&self, query: &[f32], batch: &RecordBatch, out: &mut Vec<RowAt>) -> Option<()> {
        let files = batch.column(0).as_primitive_opt::<Int32Type>()?;
        let positions = batch.column(1).as_primitive_opt::<Int64Type>()?;
        let vectors = Vectors::of(batch.column(2), self.dimension)?;
        for (row, (&file, &position)) in files.values().iter().zip(positions.values()).enumerate() {
            let known = self.places.get(usize::try_from(file).ok()?)?;
            let position = u64::try_from(position).ok()?;
            let Some(file) = *known else { continue };
            if let Some(score) = score(self.metric, query, vectors.row(row)?) {
                out.push(RowAt {
                    file,
                    row: position,
                    score,
                });
            }
        }
        Some(())
    }

    /// [`Opening::candidates`] for a batch of a code file, with estimated scores.
    fn estimates(
        &self,
        codes: &Codes,
        query: &[f32],
        batch: &RecordBatch,
        out: &mut Vec<RowAt>,
    ) -> Option<()> {
        let lists = batch.column(0).as_primitive_opt::<Int32Type>()?.values();
        let files = batch.column(1).as_primitive_opt::<Int32Type>()?;
        let positions = batch.column(2).as_primitive_opt::<Int64Type>()?;
        let column = batch.column(3).as_binary_opt::<i32>()?;
        let length = codes.product.code_len();
        let mut row = 0;
        // The rows of one list lie together, and share a table of distances.
        for run in lists.chunk_by(|a, b| a == b) {
            let start = usize::try_from(*run.first()?)
                .ok()?
                .checked_mul(self.dimension)?;
            let centroid = self
                .centroids
                .get(start..start.checked_add(self.dimension)?)?;
            let mut bytes = Vec::with_capacity(run.len().saturating_mul(length));
            for at in row..row + run.len() {
                let code = column.value(at);
                if code.len() != length {
                    return None;
                }
                bytes.extend_from_slice(code);
            }
            let scores = codes
                .estimator(self.metric, query, centroid)?
                .scores(&bytes)?;
            for (at, score) in (row..).zip(scores) {
                let known = self.places.get(usize::try_from(files.value(at)).ok()?)?;
                let position = u64::try_from(positions.value(at)).ok()?;
                if let Some(file) = *known
                    && !score.is_nan()
                {
                    out.push(RowAt {
                        file,
                        row: position,
                        score,
                    });
                }
            }
            row += run.len();
        }
        Some(())
    }
}

/// The vectors of a batch, all of one length and without NULLs.
struct Vectors<'a> {
    values: &'a [f32],
    dimension: usize,
}

impl<'a> Vectors<'a> {
    /// A scan gives a fixed-size list or a plain one; both hold their rows back to back.
    fn of(column: &'a arrow_array::ArrayRef, dimension: usize) -> Option<Self> {
        let rows = column.len();
        let values = if let Some(fixed) = column.as_fixed_size_list_opt() {
            if usize::try_from(fixed.value_length()).ok()? != dimension {
                return None;
            }
            // Already sliced to the rows of the array.
            fixed
                .values()
                .as_primitive_opt::<Float32Type>()?
                .values()
                .as_ref()
        } else {
            let list = column.as_list_opt::<i32>()?;
            if list.offsets().lengths().any(|n| n != dimension) {
                return None;
            }
            let start = usize::try_from(list.offsets().first()).ok()?;
            let all: &[f32] = list
                .values()
                .as_primitive_opt::<Float32Type>()?
                .values()
                .as_ref();
            all.get(start..)?
        };
        let values = values.get(..rows.checked_mul(dimension)?)?;
        Some(Self { values, dimension })
    }

    fn row(&self, row: usize) -> Option<&'a [f32]> {
        let start = row.checked_mul(self.dimension)?;
        self.values.get(start..start.checked_add(self.dimension)?)
    }
}

fn vector_type(dimension: usize) -> ArrowType {
    let item = Arc::new(Field::new("item", ArrowType::Float32, false));
    ArrowType::FixedSizeList(item, i32::try_from(dimension).unwrap_or(i32::MAX))
}

fn list_schema(dimension: usize) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("list_id", ArrowType::Int32, false),
        Field::new("file", ArrowType::Int32, false),
        Field::new("pos", ArrowType::Int64, false),
        Field::new("vector", vector_type(dimension), false),
    ]))
}

fn centroid_schema(dimension: usize) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("list_id", ArrowType::Int32, false),
        Field::new("vector", vector_type(dimension), false),
        Field::new("list_file", ArrowType::Int32, false),
        Field::new("row_group", ArrowType::Int32, false),
        Field::new("rows", ArrowType::Int64, false),
    ]))
}

fn files_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("path", ArrowType::Utf8, false),
        Field::new("size", ArrowType::Int64, false),
        Field::new("deletes", ArrowType::Utf8, false),
    ]))
}

pub(super) fn request(schema: &SchemaRef, columns: &[&str]) -> ScanRequest {
    let columns = columns.iter().map(|c| ColumnPath::new(*c)).collect();
    let mut request = ScanRequest::new(Arc::clone(schema), columns);
    request.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    request
}

pub(super) async fn open(
    io: &IoContext,
    file: &FileRef,
    request: &ScanRequest,
    memory: Reservation,
) -> krishiv_exec::Result<ScanStream> {
    ScanStream::open(
        io,
        &ParquetFormat,
        file.clone(),
        ByteRange::whole(file.size),
        request,
        &FormatOptions::defaults(ParquetFormat.options()),
        memory,
        ScanOptions::default(),
    )
    .await
}

pub(super) fn stored(folder: &Folder, file: &StoredFile) -> FileRef {
    FileRef {
        store: folder.store().clone(),
        path: folder.child(&file.path),
        size: file.size,
        version: VersionToken::Immutable,
        modified_micros: None,
    }
}

/// Whether every row a file has under the deletes `now` was in it under the deletes `built`. The
/// texts name the deletes, so the same ones or more of them can only have removed rows; anything
/// else (a RESTORE, a rewritten deletion vector) cannot be told, and the file is read again.
fn only_grew(built: &str, now: &str) -> bool {
    if built.is_empty() || built == now {
        return true;
    }
    let now: HashSet<&str> = now.split('\n').collect();
    built.split('\n').all(|delete| now.contains(delete))
}

/// The state of [`Session::open_index`] once the manifest is known.
pub(super) struct Reader<'a> {
    pub(super) folder: &'a Folder,
    pub(super) memory: Reservation,
}

impl Reader<'_> {
    /// The manifest of the index's newest build.
    pub(super) async fn manifest(&self, pointer: &Pointer) -> Opened<Manifest> {
        let manifest: Manifest = match self.folder.current().await? {
            Some((_, Loaded::Ready(manifest))) => *manifest,
            Some((_, Loaded::TooNew { required, .. })) => {
                return Err(unusable(format!(
                    "it needs a reader of format version {required}"
                )));
            }
            Some((_, Loaded::Damaged(reason))) => return Err(unusable(reason)),
            None => return Err(unusable("its folder is empty")),
        };
        if manifest.table_uuid != pointer.table_uuid || manifest.column_id != pointer.column_id {
            return Err(unusable("it was built for another table or column"));
        }
        Ok(manifest)
    }

    /// What the newest build holds for the files of `version`; no lists for `index_type 'none'`,
    /// or `'auto'` on a small table.
    async fn lists(&mut self, pointer: &Pointer, version: &DataFiles) -> Opened<Lists> {
        let manifest = self.manifest(pointer).await?;
        let (Kind::IvfFlat | Kind::IvfPq, Some(dimension), Some(centroids), Some(files)) = (
            manifest.kind,
            manifest.dimension,
            &manifest.centroids,
            &manifest.files,
        ) else {
            return Ok(Lists::default());
        };
        if dimension == 0 {
            return Ok(Lists::default());
        }
        let dimension =
            usize::try_from(dimension).map_err(|_| unusable("its vectors are too long"))?;
        let count =
            usize::try_from(manifest.lists).map_err(|_| unusable("it has too many lists"))?;
        let (files, places) = self.files(files, version).await?;
        let (centroids, lists) = self
            .centroids(centroids, dimension, (count, manifest.list_files.len()))
            .await?;
        let codes = match (&manifest.pq, manifest.kind) {
            (Some(pq), _) => Some(self.codes(pq, dimension, manifest.list_files.len()).await?),
            (None, Kind::IvfPq) => return Err(unusable("it has no codes")),
            (None, _) => None,
        };
        Ok(Lists {
            dimension,
            files,
            places,
            centroids,
            lists,
            list_files: manifest
                .list_files
                .iter()
                .map(|f| stored(self.folder, f))
                .collect(),
            codes,
            rows: manifest.rows,
        })
    }

    /// The codebook of an `ivf_pq` index and the files of its codes, one per list file.
    async fn codes(&mut self, pq: &Pq, dimension: usize, list_files: usize) -> Opened<Codes> {
        if pq.code_files.len() != list_files {
            return Err(unusable("some of its code files are missing"));
        }
        let (Ok(parts), Ok(centroids)) =
            (usize::try_from(pq.subspaces), usize::try_from(pq.centroids))
        else {
            return Err(unusable("its codebook is too large"));
        };
        if parts == 0 || !dimension.is_multiple_of(parts) {
            return Err(unusable("its codes do not fit its vectors"));
        }
        let width = dimension / parts;
        // The codebook grows by doubling.
        let bytes = dimension.saturating_mul(centroids).saturating_mul(4 * 2);
        self.memory.grow(bytes).await?;
        let schema = codebook_schema(width).map_err(Refused::from)?;
        let request = request(&schema, &["subspace", "code", "vector"]);
        let file = stored(self.folder, &pq.codebook);
        let mut stream = open(self.folder.io(), &file, &request, self.memory.split(0)).await?;
        let (mut codebook, mut read) = (Vec::new(), 0_usize);
        while let Some(batch) = stream.next_batch().await? {
            let columns = (
                batch.column(0).as_primitive_opt::<Int32Type>(),
                batch.column(1).as_primitive_opt::<Int32Type>(),
                Vectors::of(batch.column(2), width),
            );
            let (Some(part), Some(code), Some(vectors)) = columns else {
                return Err(unusable("its codebook has other columns"));
            };
            for (&part, &code) in part.values().iter().zip(code.values()) {
                let at = (usize::try_from(part), usize::try_from(code));
                if centroids == 0
                    || read >= parts.saturating_mul(centroids)
                    || at != (Ok(read / centroids), Ok(read % centroids))
                {
                    return Err(unusable("its codebook is not in order"));
                }
                read += 1;
            }
            codebook.extend_from_slice(vectors.values);
        }
        let product = ProductQuantizer::new(dimension, parts, centroids, codebook)
            .ok_or_else(|| unusable("its codebook is not one"))?;
        let files = pq.code_files.iter().map(|f| stored(self.folder, f));
        Ok(Codes {
            product,
            files: files.collect(),
        })
    }

    /// The covered files of the query's version, and the place among them of each file id.
    pub(super) async fn files(
        &mut self,
        table: &StoredFile,
        version: &DataFiles,
    ) -> Opened<(Vec<FileRef>, Vec<Option<u32>>)> {
        let known: HashMap<&str, &DataFileIdentity> =
            version.files.iter().map(|f| (f.name.as_str(), f)).collect();
        let schema = files_schema();
        let request = request(&schema, &["id", "path", "size", "deletes"]);
        let file = stored(self.folder, table);
        let mut stream = open(self.folder.io(), &file, &request, self.memory.split(0)).await?;
        let (mut files, mut places) = (Vec::new(), Vec::new());
        while let Some(batch) = stream.next_batch().await? {
            let entry = size_of::<Option<u32>>() + size_of::<FileRef>();
            self.memory
                .grow(batch.num_rows().saturating_mul(entry))
                .await?;
            let columns = (
                batch.column(0).as_primitive_opt::<Int32Type>(),
                batch.column(1).as_string_opt::<i32>(),
                batch.column(2).as_primitive_opt::<Int64Type>(),
                batch.column(3).as_string_opt::<i32>(),
            );
            let (Some(ids), Some(paths), Some(sizes), Some(deletes)) = columns else {
                return Err(unusable("its files table has other columns"));
            };
            for row in 0..batch.num_rows() {
                if usize::try_from(ids.value(row)) != Ok(places.len()) {
                    return Err(unusable("its files table is not in order"));
                }
                let covered = known.get(paths.value(row)).filter(|f| {
                    u64::try_from(sizes.value(row)) == Ok(f.file.size)
                        && only_grew(deletes.value(row), &f.deletes)
                });
                places.push(match covered {
                    Some(f) => {
                        let place = u32::try_from(files.len())
                            .map_err(|_| unusable("it has too many files"))?;
                        files.push(f.file.clone());
                        Some(place)
                    }
                    None => None,
                });
            }
        }
        Ok((files, places))
    }

    /// The centroids, one after the other, and where each one's list lies.
    async fn centroids(
        &mut self,
        table: &StoredFile,
        dimension: usize,
        (lists, list_files): (usize, usize),
    ) -> Opened<(Vec<f32>, Vec<List>)> {
        let bytes = lists
            .saturating_mul(dimension)
            .saturating_mul(size_of::<f32>())
            .saturating_add(lists.saturating_mul(size_of::<List>()));
        self.memory.grow_without_abort(bytes).await?;
        let schema = centroid_schema(dimension);
        let request = request(&schema, &["list_id", "vector", "list_file", "rows"]);
        let file = stored(self.folder, table);
        let mut stream = open(self.folder.io(), &file, &request, self.memory.split(0)).await?;
        let (mut centroids, mut places) = (Vec::new(), Vec::new());
        // The rows already given out in each list file: its lists lie in the order of their ids.
        let mut used = vec![0_u64; list_files];
        while let Some(batch) = stream.next_batch().await? {
            let columns = (
                batch.column(0).as_primitive_opt::<Int32Type>(),
                Vectors::of(batch.column(1), dimension),
                batch.column(2).as_primitive_opt::<Int32Type>(),
                batch.column(3).as_primitive_opt::<Int64Type>(),
            );
            let (Some(ids), Some(vectors), Some(in_files), Some(rows)) = columns else {
                return Err(unusable("its centroids have other columns"));
            };
            for row in 0..batch.num_rows() {
                if usize::try_from(ids.value(row)) != Ok(places.len()) || places.len() == lists {
                    return Err(unusable("its centroids are not in order"));
                }
                let (Ok(file), Ok(count)) = (
                    usize::try_from(in_files.value(row)),
                    u64::try_from(rows.value(row)),
                ) else {
                    return Err(unusable("a list has no place"));
                };
                let range = if count == 0 {
                    0..0
                } else {
                    let used = used
                        .get_mut(file)
                        .ok_or_else(|| unusable("a list names a file the index does not have"))?;
                    let start = *used;
                    *used = start
                        .checked_add(count)
                        .ok_or_else(|| unusable("a list is too long"))?;
                    start..*used
                };
                places.push(List { file, rows: range });
            }
            centroids.extend_from_slice(vectors.values);
        }
        if places.len() != lists {
            return Err(unusable("some of its centroids are missing"));
        }
        Ok((centroids, places))
    }
}

impl Session {
    /// Opens the index of every column a `vector_search` of `plan` searches, for its planning.
    pub(crate) async fn open_vector_indexes(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
    ) -> Result<Vec<Arc<dyn VectorIndex>>, KrishivError> {
        let mut held = Vec::new();
        let mut searched = Vec::new();
        let of = |node: &PlanNode| match node {
            PlanNode::VectorSearch { input, search } => {
                let (scan, column, _) = searched_column(input, &search.column)?;
                Some((scan.clone(), column.name.clone()))
            }
            _ => None,
        };
        searches(plan, &of, &mut HashSet::new(), &mut searched);
        for (scan, column) in &searched {
            if let Some(index) = env.catalog.vector_index(scan, column) {
                held.push(index);
                continue;
            }
            match Box::pin(self.open_index(scan, column, env)).await {
                Ok(Some(index)) => {
                    let index: Arc<dyn VectorIndex> = Arc::new(index);
                    env.catalog.add_vector_index(scan, column, &index);
                    held.push(index);
                }
                Ok(None) => {}
                Err(Refused::Unusable(reason)) => {
                    tracing::warn!(%column, %reason, "an AI index is not used; the search is exact");
                }
                Err(Refused::Failed(error)) => return Err(error),
            }
        }
        Ok(held)
    }

    /// The table a scan reads, as the statements on its index name it; `None` for one that cannot
    /// have an index.
    pub(super) fn index_table_of(&self, scan: &Scan, env: &QueryEnv) -> Opened<Option<On>> {
        let ReadSource::Table { name, .. } = &scan.source else {
            return Ok(None);
        };
        if crate::system::is_system_table(name) {
            return Ok(None);
        }
        if env.catalog.declared_provider(name, scan.version).is_some() {
            let vended = name.first().is_some_and(|catalog| {
                self.declared_catalogs().storage(catalog) == Some(CatalogStorage::Vended)
            });
            return if vended {
                Ok(None)
            } else {
                Ok(Some(On::declared(name)?))
            };
        }
        #[cfg(feature = "delta")]
        if let Some(key) = env.catalog.permanent_entry(name)
            && let Some((namespace, table)) = key.split_once('.')
            && let Some(table) = self.state.catalog.store.table(namespace, table)
            && table.view.is_none()
            && crate::table_commands::is_delta_table(&table)
        {
            return Ok(Some(On::delta(table)));
        }
        Ok(None)
    }

    /// The index on `column` of the table `scan` reads, matched with the files of the version it
    /// reads; `None` when the table has none.
    async fn open_index(&self, scan: &Scan, column: &str, env: &QueryEnv) -> Opened<Option<Index>> {
        let Some(on) = self.index_table_of(scan, env)? else {
            return Ok(None);
        };
        let state = self.ai_index_property(&on, "", Op::Get).await?;
        let Held::Ours(pointer, _) = state.held() else {
            return Ok(None);
        };
        let Some(version) = env.catalog.provider(scan)?.data_files()? else {
            return Ok(None);
        };
        let same_column = version
            .columns
            .iter()
            .any(|(name, id)| name == column && *id == pointer.column_id);
        if !same_column {
            return Ok(None);
        }

        let folder = self.ai_index_folder(&on, &pointer.location)?;
        let pool = Arc::clone(&self.state.memory);
        let consumer = pool.register("ai index", None);
        let registered = Unregister {
            memory: Arc::clone(&pool),
            consumer,
        };
        let mut reader = Reader {
            folder: &folder,
            memory: Reservation::new(pool, consumer),
        };
        let lists = match reader.lists(&pointer, &version).await {
            Ok(lists) => lists,
            // The metric is the index's all the same: the search is exact under it.
            Err(Refused::Unusable(reason)) => {
                tracing::warn!(%column, %reason, "an AI index is not used; the search is exact");
                // What was read for the lists is dropped, so its bytes go back.
                reader.memory.shrink(reader.memory.size());
                Lists::default()
            }
            Err(failed) => return Err(failed),
        };
        Ok(Some(Index(Arc::new(Opening {
            name: pointer.name.clone(),
            metric: match pointer.metric {
                Metric::Cosine => VectorMetric::Cosine,
                Metric::L2 => VectorMetric::L2,
                Metric::InnerProduct => VectorMetric::InnerProduct,
            },
            dimension: lists.dimension,
            files: lists.files,
            places: lists.places,
            centroids: lists.centroids,
            lists: lists.lists,
            list_files: lists.list_files,
            codes: lists.codes,
            rows: lists.rows,
            io: folder.io().clone(),
            _held: reader.memory,
            _registered: registered,
        }))))
    }
}

/// The scan and column that `of` finds in the nodes of `plan`, those of its subqueries included.
pub(super) fn searches(
    plan: &Arc<LogicalPlan>,
    of: &dyn Fn(&PlanNode) -> Option<(Scan, String)>,
    seen: &mut HashSet<usize>,
    out: &mut Vec<(Scan, String)>,
) {
    if !seen.insert(Arc::as_ptr(plan).addr()) {
        return;
    }
    out.extend(of(&plan.node));
    let mut below = Vec::new();
    plan.for_each_child(&mut |child| below.push(Arc::clone(child)));
    plan.for_each_expr(&mut |e| crate::recursion::subquery_plans(e, &mut below));
    for child in &below {
        searches(child, of, seen, out);
    }
}

#[cfg(test)]
mod tests {
    use super::{VectorMetric, only_grew, score};

    #[test]
    fn a_file_is_covered_only_while_its_deletes_grow() {
        assert!(only_grew("", ""));
        assert!(only_grew("", "a@1+0"));
        assert!(only_grew("a@1+0", "a@1+0"));
        assert!(only_grew("a@1+0", "a@1+0\nb@2+0"));
        // A RESTORE brought rows back, or another deletion vector replaced the first.
        assert!(!only_grew("a@1+0", ""));
        assert!(!only_grew("a@1+0", "b@2+0"));
        assert!(!only_grew("a@1+0\nb@2+0", "a@1+0"));
    }

    #[test]
    fn a_row_without_a_score_is_no_candidate() {
        assert_eq!(score(VectorMetric::Cosine, &[1.0, 0.0], &[0.0, 0.0]), None);
        assert_eq!(score(VectorMetric::L2, &[1.0], &[f32::NAN]), None);
        assert_eq!(score(VectorMetric::L2, &[1.0], &[4.0]), Some(3.0));
        assert_eq!(
            score(VectorMetric::InnerProduct, &[2.0], &[f32::INFINITY]),
            Some(f64::INFINITY)
        );
    }
}
