// SPDX-License-Identifier: Apache-2.0
//! Building an AI index: one read of the table at one version, checked, clustered and written
//! as Parquet files below the index's folder (design `ai-index-0.4-impl.md` §4, §5).
//!
//! Every pass is an engine query over [`MappedScan`]s of the same row-level read, so scans,
//! sorts and grouping run under the query's own memory budget and spill. A vector travels
//! through them as `BINARY` (little-endian `f32`s) and is a list again only in the file.

pub(super) mod keyword;

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeListArray, Float32Array,
    Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::StreamExt;
use krishiv_common::error::{
    ErrorClass, KrishivAiIndexDimensionMismatch, KrishivAiIndexKeyNotUnique, KrishivAiIndexKeyNull,
    KrishivError,
};
use krishiv_exec::ScanPushdown;
use krishiv_exec::planner::{
    BatchMap, DataFiles, MappedScan, RowLevelOperation, RowLevelTable, TableProvider,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_io::ColumnPath;
use krishiv_io::io::Upload;
use krishiv_kernels::kmeans;
use krishiv_kernels::pq::ProductQuantizer;
use krishiv_memory::{ConsumerId, MemoryPool, Reservation};
use krishiv_plan::analyzer::TableColumn;
use krishiv_sql::ParserOptions;
use krishiv_types::DataType;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use sha2::{Digest as _, Sha256};

use super::manifest::{Folder, Keyword, Pq, StoredFile};
use super::options::{IndexSpec, Kind, Metric};
use super::pq::{self, Encoder};
use crate::dataframe::DataFrame;
use crate::functions::{col, expr_with};
use crate::session::{Session, internal};
use crate::table_commands::row_level::{Target, ident};

/// Below this many vectors an `auto` index has no lists: an exact search is fast enough.
const LISTS_FROM: u64 = 100_000;
/// Rows of the training sample per list.
const SAMPLE_PER_LIST: u64 = 64;
const ITERATIONS: u32 = 10;
/// The seed of the sample and of the centroids: a build of the same files gives the same index.
const SEED: u64 = 42;
/// A row group ends with its list, or at this size.
const BLOCK_BYTES: usize = 4 << 20;
/// Codes are small, and a search reads a few lists of them: their row groups are smaller.
const CODE_BLOCK_BYTES: usize = 1 << 20;
/// Vector bytes given to the Parquet writer at once.
const CHUNK_BYTES: usize = 1 << 20;
/// What the list writer keeps for the parts of its upload, one filling and one in flight. It is
/// reserved before the rows are sorted: a sort takes the memory that is left, and the writer
/// can't ask it back.
const UPLOAD_BYTES: usize = 10 << 20;
/// Row groups after which the next list starts a new file (Parquet numbers them with 16 bits).
pub(super) const GROUPS_PER_FILE: i32 = 16_384;

/// The table one build reads.
pub(super) struct Source<'a> {
    pub(super) session: &'a Session,
    pub(super) parser: &'a ParserOptions,
    /// The table's rows with their file and position, deletes applied.
    pub(super) table: Arc<dyn RowLevelTable>,
    /// Its columns and the two row id columns.
    pub(super) columns: Vec<TableColumn>,
    /// The files of the same version.
    pub(super) files: DataFiles,
    /// The table's name as errors show it.
    pub(super) shown: String,
    pub(super) spec: &'a IndexSpec,
    pub(super) threads: NonZeroUsize,
}

/// What a build wrote.
#[derive(Debug)]
pub(super) struct Built {
    pub(super) kind: Kind,
    pub(super) dimension: Option<u32>,
    pub(super) rows: u64,
    pub(super) lists: u32,
    pub(super) seed: u64,
    pub(super) centroids: Option<StoredFile>,
    pub(super) list_files: Vec<StoredFile>,
    pub(super) files: Option<StoredFile>,
    pub(super) pq: Option<Pq>,
    pub(super) keyword: Option<Keyword>,
}

/// Unregisters the build's memory consumer on every path, a dropped future included.
pub(super) struct Unregister {
    pub(super) memory: Arc<dyn MemoryPool>,
    pub(super) consumer: ConsumerId,
}

impl Drop for Unregister {
    fn drop(&mut self) {
        self.memory.unregister(self.consumer);
    }
}

/// Stops the training when the statement's future is dropped.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// The centroids of the lists, and of an `ivf_pq` index its quantizer.
type Trained = (Arc<[f32]>, Option<Arc<ProductQuantizer>>);

/// The memory [`train_quantizer`] takes for `rows` vectors, its codebook included.
fn quantizer_bytes(rows: usize, dim: usize) -> usize {
    let parts = pq::subspaces(dim).max(1);
    let width = dim / parts;
    // The list of each row; one part of every row; the codebook, which grows by doubling.
    rows.saturating_mul(4)
        .saturating_add(rows.saturating_mul(width).saturating_mul(4))
        .saturating_add(dim.saturating_mul(pq::CENTROIDS).saturating_mul(4 * 2))
        .saturating_add(kmeans::train_bytes(rows, width, pq::CENTROIDS))
}

/// A quantizer for what is left of each vector of `data` without its list's centroid; `data`
/// holds that afterwards.
fn train_quantizer(
    data: &mut [f32],
    dim: usize,
    centroids: &[f32],
    lists: &kmeans::KMeansOptions,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<ProductQuantizer>, kmeans::KMeansError> {
    let rows = data.len() / dim;
    let mut list_of = vec![0_u32; rows];
    kmeans::assign(data, dim, centroids, &mut list_of);
    for (vector, list) in data.chunks_exact_mut(dim).zip(list_of) {
        if let Some(centroid) = centroids.chunks_exact(dim).nth(list as usize) {
            pq::subtract(vector, centroid);
        }
    }
    let (parts, k) = (pq::subspaces(dim), rows.min(pq::CENTROIDS));
    ProductQuantizer::train(data, dim, parts, k, |part, width, k| {
        let options = kmeans::KMeansOptions {
            k,
            iterations: ITERATIONS,
            seed: SEED,
            spherical: false,
            threads: lists.threads,
        };
        kmeans::train(part, width, &options, stop)
    })
}

/// What the first pass finds.
struct Found {
    dimension: Option<usize>,
    /// Vectors that have a score.
    rows: u64,
}

impl Source<'_> {
    /// Checks the table, then writes the files of the build `build` below `folder`. A failed
    /// build leaves what it wrote to the caller, which removes the build's folder.
    pub(super) async fn build(&self, folder: &Folder, build: &str) -> Result<Built, KrishivError> {
        self.check_key().await?;
        let mut built = if self.spec.has_vectors() {
            self.vectors(folder, build).await?
        } else {
            Built {
                kind: Kind::None,
                dimension: None,
                rows: 0,
                lists: 0,
                seed: SEED,
                centroids: None,
                list_files: Vec::new(),
                files: None,
                pq: None,
                keyword: None,
            }
        };
        if let Some(column) = &self.spec.keyword {
            let keyword = self.keyword(folder, build, column).await?;
            if !self.spec.has_vectors() {
                built.rows = keyword.documents;
            }
            if built.files.is_none() {
                built.files = Some(store(folder, build, "files", &self.files_batch()?).await?);
            }
            built.keyword = Some(keyword);
        }
        Ok(built)
    }

    /// The vector part of a build.
    async fn vectors(&self, folder: &Folder, build: &str) -> Result<Built, KrishivError> {
        let found = self.measure().await?;
        let none = Built {
            kind: Kind::None,
            dimension: found.dimension.and_then(|d| u32::try_from(d).ok()),
            rows: found.rows,
            lists: 0,
            seed: SEED,
            centroids: None,
            list_files: Vec::new(),
            files: None,
            pq: None,
            keyword: None,
        };
        let lists = match self.spec.kind {
            Kind::None => return Ok(none),
            Kind::Auto if found.rows < LISTS_FROM => return Ok(none),
            Kind::Auto | Kind::IvfFlat | Kind::IvfPq => list_count(found.rows),
        };
        let Some(dim) = found.dimension.filter(|_| lists > 0) else {
            return Ok(none);
        };
        let memory = Arc::clone(&self.session.state.memory);
        let consumer = memory.register("ai index build", None);
        let _unregister = Unregister {
            memory: Arc::clone(&memory),
            consumer,
        };
        let mut held = Reservation::new(memory, consumer);
        let Some((centroids, product)) = self.train(dim, lists, found.rows, &mut held).await?
        else {
            return Ok(none);
        };
        let lists = centroids.len() / dim;
        held.grow(BLOCK_BYTES.saturating_mul(2).saturating_add(UPLOAD_BYTES))
            .await?;
        let mut writer = ListWriter::new(folder, build, dim, lists, held)?;
        if let Some(product) = &product {
            writer.encode_with(Encoder {
                product: Arc::clone(product),
                centroids: Arc::clone(&centroids),
                normalise: self.spec.metric == Metric::Cosine,
            });
        }
        let mut rows = self
            .assigned(dim, Arc::clone(&centroids))?
            .execute_stream()
            .await?;
        while let Some(batch) = rows.next().await {
            writer.write(&batch?).await?;
        }
        let (list_files, code_files, places) = writer.finish().await?;
        let pq = match &product {
            None => None,
            Some(product) => Some(codebook(folder, build, product, code_files).await?),
        };
        let centroids_file = places.batch(&centroids, dim)?;
        let files = self.files_batch()?;
        Ok(Built {
            kind: if pq.is_some() {
                Kind::IvfPq
            } else {
                Kind::IvfFlat
            },
            lists: u32::try_from(lists).map_err(|_| internal("too many lists".to_owned()))?,
            centroids: Some(store(folder, build, "centroids", &centroids_file).await?),
            files: Some(store(folder, build, "files", &files).await?),
            list_files,
            pq,
            ..none
        })
    }

    /// The key columns hold no NULL and no value twice. The errors name columns, never values.
    async fn check_key(&self) -> Result<(), KrishivError> {
        let key = &self.spec.key;
        if key.is_empty() {
            return Ok(());
        }
        let table = Target {
            table: Arc::clone(&self.table),
            op: RowLevelOperation::Delete,
            files: None,
        };
        let frame = self.frame(&self.columns, Arc::new(table));
        let nulls = key
            .iter()
            .map(|k| expr_with(&format!("count_if({} IS NULL)", ident(k)), self.parser))
            .collect::<Result<Vec<_>, _>>()?;
        let counts = frame.agg(nulls).collect().await?;
        for (i, column) in key.iter().enumerate() {
            if number(&counts, i)?.unwrap_or(0) > 0 {
                return Err(KrishivAiIndexKeyNull {
                    index: self.spec.name.clone(),
                    table: self.shown.clone(),
                    column: column.clone(),
                }
                .into());
            }
        }
        let twice = frame
            .group_by(key.iter().map(|k| col(&ident(k))).collect::<Vec<_>>())
            .agg([expr_with("count(*) AS __krishiv_rows", self.parser)?])
            .filter(expr_with("__krishiv_rows > 1", self.parser)?)
            .select([col("__krishiv_rows")])
            .limit(1)
            .collect()
            .await?;
        if twice.iter().any(|b| b.num_rows() > 0) {
            return Err(KrishivAiIndexKeyNotUnique {
                index: self.spec.name.clone(),
                table: self.shown.clone(),
                columns: key.join(", "),
            }
            .into());
        }
        Ok(())
    }

    /// The vectors' one dimension and how many have a score.
    async fn measure(&self) -> Result<Found, KrishivError> {
        let metric = self.spec.metric;
        let ids = Arc::new(self.file_ids()?);
        let schema = schema([
            ("dim", ArrowType::Int32),
            ("scored", ArrowType::Boolean),
            ("file", ArrowType::Int32),
            ("pos", ArrowType::Int64),
        ]);
        let out = Arc::clone(&schema);
        let frame = self.mapped(
            &self.spec.column,
            &[
                ("dim", DataType::Integer),
                ("scored", DataType::Boolean),
                ("file", DataType::Integer),
                ("pos", DataType::Long),
            ],
            schema,
            Arc::new(move |batch| {
                let rows = Rows::of(batch, &ids)?;
                let (mut dims, mut scores) = (Vec::new(), Vec::new());
                let (mut files, mut positions) = (Vec::new(), Vec::new());
                for i in 0..batch.num_rows() {
                    let Some(v) = rows.vector(i) else { continue };
                    dims.push(length(v.values.len())?);
                    scores.push(v.scored(metric));
                    files.push(rows.file(i)?);
                    positions.push(rows.positions.value(i));
                }
                record(
                    &out,
                    vec![
                        Arc::new(Int32Array::from(dims)),
                        Arc::new(BooleanArray::from(scores)),
                        Arc::new(Int32Array::from(files)),
                        Arc::new(Int64Array::from(positions)),
                    ],
                )
            }),
        );
        let found = frame
            .agg([
                expr_with("CAST(min(dim) AS BIGINT)", self.parser)?,
                expr_with("CAST(max(dim) AS BIGINT)", self.parser)?,
                expr_with("count_if(scored)", self.parser)?,
            ])
            .collect()
            .await?;
        let (Some(min), Some(max)) = (number(&found, 0)?, number(&found, 1)?) else {
            return Ok(Found {
                dimension: None,
                rows: 0,
            });
        };
        if min != max {
            let first = frame
                .order_by([col("file"), col("pos")])
                .limit(1)
                .select([expr_with("CAST(dim AS BIGINT)", self.parser)?])
                .collect()
                .await?;
            let expected = number(&first, 0)?.unwrap_or(max);
            return Err(KrishivAiIndexDimensionMismatch {
                index: self.spec.name.clone(),
                table: self.shown.clone(),
                column: self.spec.column.clone(),
                expected: expected.to_string(),
                actual: if expected == min { max } else { min }.to_string(),
            }
            .into());
        }
        Ok(Found {
            dimension: usize::try_from(max).ok().filter(|d| *d > 0),
            rows: number(&found, 2)?
                .and_then(|n| u64::try_from(n).ok())
                .unwrap_or(0),
        })
    }

    /// The centroids of a sample: the rows with the smallest hash of their place, so a build of
    /// the same files takes the same rows. `None` when no vector is finite. For `ivf_pq` the same
    /// sample trains the product quantizer.
    async fn train(
        &self,
        dim: usize,
        lists: usize,
        rows: u64,
        held: &mut Reservation,
    ) -> Result<Option<Trained>, KrishivError> {
        let coded = self.spec.kind == Kind::IvfPq;
        // The quantizer clusters each part of the vectors into its own centroids.
        let clusters = if coded {
            lists.max(pq::CENTROIDS)
        } else {
            lists
        };
        let sample = u64::try_from(clusters)
            .unwrap_or(u64::MAX)
            .saturating_mul(SAMPLE_PER_LIST)
            .min(rows);
        let sample = i32::try_from(sample).unwrap_or(i32::MAX);
        let most = usize::try_from(sample).unwrap_or(0);
        let values = most.saturating_mul(dim);
        // The sample, the centroids it gives (kept for the assignment) and the training's own.
        let bytes = values
            .saturating_add(lists.saturating_mul(dim))
            .saturating_mul(4)
            .saturating_add(kmeans::train_bytes(most, dim, lists))
            .saturating_add(if coded { quantizer_bytes(most, dim) } else { 0 });
        held.grow(bytes).await?;
        let mut data: Vec<f32> = Vec::with_capacity(values);
        match self.take_sample(most, &mut data, true).await {
            // The top-N that a limit plans holds several copies of the sample and cannot
            // spill. A sort can, and its stream is left once the sample is complete.
            Err(e) if out_of_memory(&e) => {
                data.clear();
                self.take_sample(most, &mut data, false).await?;
            }
            taken => taken?,
        }
        let spherical = self.spec.metric == Metric::Cosine;
        let k = lists.min(data.len() / dim);
        if k == 0 {
            return Ok(None);
        }
        let options = kmeans::KMeansOptions {
            k,
            iterations: ITERATIONS,
            seed: SEED,
            spherical,
            threads: self.threads,
        };
        let stop = Arc::new(AtomicBool::new(false));
        let _stop = StopOnDrop(Arc::clone(&stop));
        // The sample's reservation goes with it: a cancelled statement's bytes stay reserved
        // until the training has seen the stop.
        let scratch = held.split(bytes);
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.session
            .state
            .runtime
            .executor
            .spawn_blocking(Box::new(move || {
                let stop = || stop.load(Ordering::Relaxed);
                let out = kmeans::train(&data, dim, &options, &stop).and_then(|centroids| {
                    let product = if coded {
                        train_quantizer(&mut data, dim, &centroids, &options, &stop)?
                    } else {
                        None
                    };
                    Ok((centroids, product))
                });
                drop(data);
                drop(tx.send((out, scratch)));
            }))
            .await?;
        let (trained, mut scratch) = rx.await.map_err(|_| {
            internal("the training of an AI index ended without a result".to_owned())
        })?;
        let (centroids, product) =
            trained.map_err(|e| internal(format!("training the lists of an AI index: {e}")))?;
        if coded && product.is_none() {
            return Err(internal(
                "an AI index's vectors gave no codebook".to_owned(),
            ));
        }
        let kept = centroids
            .len()
            .saturating_add(product.as_ref().map_or(0, |p| p.codebook().len()));
        scratch.shrink(bytes.saturating_sub(kept.saturating_mul(4)));
        held.absorb(scratch)?;
        Ok(Some((centroids.into(), product.map(Arc::new))))
    }

    /// Appends to `data` the first `most` vectors in the order of the sample, through a top-N
    /// when `top_n` and else through a sort.
    async fn take_sample(
        &self,
        most: usize,
        data: &mut Vec<f32>,
        top_n: bool,
    ) -> Result<(), KrishivError> {
        let mut sample = self
            .sample()?
            .order_by([col("hash"), col("file"), col("pos")]);
        if top_n {
            sample = sample.limit(i32::try_from(most).unwrap_or(i32::MAX));
        }
        let mut taken = sample.select([col("vector")]).execute_stream().await?;
        let spherical = self.spec.metric == Metric::Cosine;
        let mut left = most;
        while left > 0
            && let Some(batch) = taken.next().await
        {
            let batch = batch?;
            let vectors = binary(batch.column(0))?;
            for bytes in vectors.iter().flatten().take(left) {
                left -= 1;
                let start = data.len();
                data.extend(floats(bytes));
                // A vector too small to have a length says nothing about directions.
                if spherical && !kmeans::normalize(&mut data[start..]) {
                    data.truncate(start);
                }
            }
        }
        Ok(())
    }

    /// The finite vectors that have a score, with the hash that orders the sample.
    fn sample(&self) -> Result<DataFrame, KrishivError> {
        let metric = self.spec.metric;
        let ids = Arc::new(self.file_ids()?);
        let schema = placed("hash", ArrowType::Int64);
        let out = Arc::clone(&schema);
        Ok(self.mapped(
            &self.spec.column,
            &placed_columns("hash", DataType::Long),
            schema,
            Arc::new(move |batch| {
                let rows = Rows::of(batch, &ids)?;
                let mut hashes = Vec::new();
                let mut kept = Placed::default();
                for i in 0..batch.num_rows() {
                    let Some(v) = rows.vector(i) else { continue };
                    if !v.scored(metric) || !v.values.iter().all(|x| x.is_finite()) {
                        continue;
                    }
                    let (file, position) = (rows.file(i)?, rows.positions.value(i));
                    hashes.push(place_hash(file, position));
                    kept.push(file, position, v.values);
                }
                kept.batch(&out, Arc::new(Int64Array::from(hashes)))
            }),
        ))
    }

    /// Every vector that has a score with its list, in the order of the list files.
    fn assigned(&self, dim: usize, centroids: Arc<[f32]>) -> Result<DataFrame, KrishivError> {
        let metric = self.spec.metric;
        let ids = Arc::new(self.file_ids()?);
        let schema = placed("list", ArrowType::Int32);
        let out = Arc::clone(&schema);
        let frame = self.mapped(
            &self.spec.column,
            &placed_columns("list", DataType::Integer),
            schema,
            Arc::new(move |batch| {
                let rows = Rows::of(batch, &ids)?;
                let mut data: Vec<f32> = Vec::new();
                let mut kept = Placed::default();
                for i in 0..batch.num_rows() {
                    let Some(v) = rows.vector(i).filter(|v| v.scored(metric)) else {
                        continue;
                    };
                    if v.values.len() != dim {
                        return Err(internal("a vector's length changed in a build".to_owned()));
                    }
                    let start = data.len();
                    data.extend_from_slice(v.values);
                    if metric == Metric::Cosine {
                        // One without a length keeps its values: any list will do.
                        let _normal = kmeans::normalize(&mut data[start..]);
                    }
                    kept.push(rows.file(i)?, rows.positions.value(i), v.values);
                }
                let mut lists = vec![0_u32; kept.files.len()];
                kmeans::assign(&data, dim, &centroids, &mut lists);
                let lists = lists
                    .into_iter()
                    .map(|l| i32::try_from(l).map_err(|_| internal("a list's number".to_owned())))
                    .collect::<Result<Vec<_>, _>>()?;
                kept.batch(&out, Arc::new(Int32Array::from(lists)))
            }),
        );
        Ok(frame.order_by([col("list"), col("file"), col("pos")]))
    }

    /// The column `column` of every row with its place, through `map`.
    fn mapped(
        &self,
        column: &str,
        columns: &[(&str, DataType)],
        schema: SchemaRef,
        map: BatchMap,
    ) -> DataFrame {
        let read = [ROW_FILE_COLUMN, ROW_POSITION_COLUMN, column]
            .map(ColumnPath::new)
            .to_vec();
        let columns: Vec<TableColumn> = columns
            .iter()
            .map(|(name, data_type)| TableColumn {
                name: (*name).to_owned(),
                data_type: data_type.clone(),
                nullable: false,
                char_varchar: None,
            })
            .collect();
        let table = Arc::clone(&self.table);
        self.frame(
            &columns,
            Arc::new(Lazy {
                table,
                read,
                schema,
                map,
            }),
        )
    }

    fn frame(&self, columns: &[TableColumn], provider: Arc<dyn TableProvider>) -> DataFrame {
        let catalog = &self.session.state.catalog;
        let (name, entry) = catalog.put_hidden_provider(columns.to_vec(), provider);
        self.session.hidden_frame(&name, entry, columns).internal()
    }

    /// Each data file's row in `files.parquet`, by what a scan names it with: the build reads
    /// through a row-level scan, which names a Delta file by its path in the log.
    fn file_ids(&self) -> Result<HashMap<Vec<u8>, i32>, KrishivError> {
        let mut ids = HashMap::new();
        for (i, f) in self.files.files.iter().enumerate() {
            let id = length(i)?;
            ids.insert(f.row_file.clone(), id);
            ids.insert(f.name.as_bytes().to_vec(), id);
        }
        Ok(ids)
    }

    fn files_batch(&self) -> Result<RecordBatch, KrishivError> {
        let files = &self.files.files;
        let ids = (0..files.len())
            .map(length)
            .collect::<Result<Vec<_>, _>>()?;
        let sizes = files
            .iter()
            .map(|f| i64::try_from(f.file.size).map_err(|_| internal("a file's size".to_owned())))
            .collect::<Result<Vec<_>, _>>()?;
        let paths = files.iter().map(|f| f.name.clone());
        let deletes = files.iter().map(|f| f.deletes.clone());
        record(
            &schema([
                ("id", ArrowType::Int32),
                ("path", ArrowType::Utf8),
                ("size", ArrowType::Int64),
                ("deletes", ArrowType::Utf8),
            ]),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from_iter_values(paths)),
                Arc::new(Int64Array::from(sizes)),
                Arc::new(StringArray::from_iter_values(deletes)),
            ],
        )
    }
}

/// A [`MappedScan`] made when the query opens its table.
struct Lazy {
    table: Arc<dyn RowLevelTable>,
    read: Vec<ColumnPath>,
    schema: SchemaRef,
    map: BatchMap,
}

impl std::fmt::Debug for Lazy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lazy")
            .field("table", &self.table)
            .field("read", &self.read)
            .finish_non_exhaustive()
    }
}

impl TableProvider for Lazy {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(MappedScan::new(
            self.table.scan()?,
            self.read.clone(),
            Arc::clone(&self.schema),
            Arc::clone(&self.map),
        )))
    }
}

/// Whether a query ended for want of memory.
fn out_of_memory(error: &KrishivError) -> bool {
    let memory = |c: ErrorClass| {
        matches!(
            c,
            ErrorClass::UnableToAcquireMemory | ErrorClass::KrishivQueryAbortedOutOfMemory
        )
    };
    memory(error.error_class()) || error.causes().any(|c| memory(c.error_class()))
}

/// `ceil(sqrt(rows))`.
fn list_count(rows: u64) -> usize {
    let root = rows.isqrt();
    let up = root + u64::from(root * root < rows);
    usize::try_from(up).unwrap_or(usize::MAX)
}

/// A fixed mix of a row's place and the seed (splitmix64), so a sample has no order in it.
fn place_hash(file: i32, position: i64) -> i64 {
    let mix = |x: u64| {
        let x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    };
    let file = u64::from(file.unsigned_abs());
    mix(mix(mix(SEED) ^ file) ^ position.cast_unsigned()).cast_signed()
}

fn length(n: usize) -> Result<i32, KrishivError> {
    i32::try_from(n).map_err(|_| internal(format!("{n} is too many for an AI index")))
}

fn schema<const N: usize>(fields: [(&str, ArrowType); N]) -> SchemaRef {
    let fields = fields.map(|(name, data_type)| Field::new(name, data_type, false));
    Arc::new(Schema::new(fields.to_vec()))
}

/// The schema of rows with a place and a vector, after `first`.
fn placed(first: &str, data_type: ArrowType) -> SchemaRef {
    schema([
        (first, data_type),
        ("file", ArrowType::Int32),
        ("pos", ArrowType::Int64),
        ("vector", ArrowType::BinaryView),
    ])
}

fn placed_columns(first: &str, data_type: DataType) -> [(&str, DataType); 4] {
    [
        (first, data_type),
        ("file", DataType::Integer),
        ("pos", DataType::Long),
        ("vector", DataType::Binary),
    ]
}

fn record(schema: &SchemaRef, columns: Vec<ArrayRef>) -> Result<RecordBatch, KrishivError> {
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| internal(format!("a batch of an AI index: {e}")))
}

/// The `BIGINT` in the first row's column `i`.
fn number(batches: &[RecordBatch], i: usize) -> Result<Option<i64>, KrishivError> {
    let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
        return Ok(None);
    };
    let column = batch
        .column(i)
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| internal("a count of an AI index is not a BIGINT".to_owned()))?;
    Ok(column.is_valid(0).then(|| column.value(0)))
}

/// `column` as binary views, whichever binary form the engine gave it.
fn binary(column: &ArrayRef) -> Result<BinaryViewArray, KrishivError> {
    if let Some(views) = column.as_binary_view_opt() {
        return Ok(views.clone());
    }
    let cast = arrow_cast::cast(column, &ArrowType::BinaryView)
        .map_err(|e| internal(format!("a vector of an AI index: {e}")))?;
    Ok(cast.as_binary_view().clone())
}

fn floats(bytes: &[u8]) -> impl Iterator<Item = f32> + '_ {
    let (values, _) = bytes.as_chunks::<4>();
    values.iter().map(|b| f32::from_le_bytes(*b))
}

/// One vector of the table.
struct Vector<'a> {
    values: &'a [f32],
    nulls: bool,
}

impl Vector<'_> {
    /// Whether the metric gives it a score. One that is only too small for the cosine's
    /// arithmetic counts: a search scores the row itself and leaves it out then.
    fn scored(&self, metric: Metric) -> bool {
        !self.nulls
            && !self.values.is_empty()
            && (metric != Metric::Cosine || self.values.iter().any(|x| *x != 0.0))
    }
}

/// A batch of the row file, row position and vector columns.
struct Rows<'a> {
    ids: &'a HashMap<Vec<u8>, i32>,
    files: BinaryViewArray,
    positions: &'a Int64Array,
    vectors: &'a ArrayRef,
    values: &'a Float32Array,
}

impl<'a> Rows<'a> {
    fn of(batch: &'a RecordBatch, ids: &'a HashMap<Vec<u8>, i32>) -> Result<Self, KrishivError> {
        let wrong = || internal("an AI index read a batch of another shape".to_owned());
        let [files, positions, vectors] = batch.columns() else {
            return Err(wrong());
        };
        let values = if let Some(list) = vectors.as_list_opt::<i32>() {
            list.values()
        } else if let Some(list) = vectors.as_fixed_size_list_opt() {
            list.values()
        } else {
            return Err(wrong());
        };
        Ok(Self {
            ids,
            files: binary(files)?,
            positions: positions.as_primitive_opt().ok_or_else(wrong)?,
            vectors,
            values: values.as_primitive_opt::<Float32Type>().ok_or_else(wrong)?,
        })
    }

    fn file(&self, row: usize) -> Result<i32, KrishivError> {
        self.ids
            .get(self.files.value(row))
            .copied()
            .ok_or_else(|| internal("a row of a file its table does not list".to_owned()))
    }

    /// The row's vector, `None` for NULL.
    fn vector(&self, row: usize) -> Option<Vector<'a>> {
        if self.vectors.is_null(row) {
            return None;
        }
        let (start, len) = if let Some(list) = self.vectors.as_list_opt::<i32>() {
            let start = usize::try_from(list.value_offsets()[row]).ok()?;
            (start, usize::try_from(list.value_length(row)).ok()?)
        } else {
            let list = self.vectors.as_fixed_size_list_opt()?;
            let len = usize::try_from(list.value_length()).ok()?;
            (row.checked_mul(len)?, len)
        };
        let nulls = self
            .values
            .nulls()
            .is_some_and(|n| n.slice(start, len).null_count() > 0);
        let values = self.values.values().get(start..start + len)?;
        Some(Vector { values, nulls })
    }
}

/// Rows with a place and a vector.
#[derive(Default)]
struct Placed {
    files: Vec<i32>,
    positions: Vec<i64>,
    vectors: Vec<Vec<u8>>,
}

impl Placed {
    fn push(&mut self, file: i32, position: i64, vector: &[f32]) {
        self.files.push(file);
        self.positions.push(position);
        self.vectors
            .push(vector.iter().flat_map(|x| x.to_le_bytes()).collect());
    }

    fn batch(self, schema: &SchemaRef, first: ArrayRef) -> Result<RecordBatch, KrishivError> {
        record(
            schema,
            vec![
                first,
                Arc::new(Int32Array::from(self.files)),
                Arc::new(Int64Array::from(self.positions)),
                Arc::new(BinaryViewArray::from_iter_values(self.vectors)),
            ],
        )
    }
}

/// Bytes on their way to one object, counted and hashed.
struct Sink {
    upload: Upload,
    relative: String,
    sha256: Sha256,
    size: u64,
}

impl Sink {
    fn open(folder: &Folder, build: &str, name: &str) -> Result<Self, KrishivError> {
        let relative = format!("{build}/{name}.parquet");
        Ok(Self {
            upload: folder
                .io()
                .upload(folder.store(), folder.child(&relative))?,
            relative,
            sha256: Sha256::new(),
            size: 0,
        })
    }

    async fn write(&mut self, bytes: Vec<u8>) -> Result<(), KrishivError> {
        self.sha256.update(&bytes);
        self.size += bytes.len() as u64;
        self.upload.write(bytes.into()).await
    }

    async fn finish(self) -> Result<StoredFile, KrishivError> {
        self.upload.finish().await?;
        let sha256 = self.sha256.finalize();
        Ok(StoredFile {
            path: self.relative,
            size: self.size,
            sha256: sha256.iter().map(|b| format!("{b:02x}")).collect(),
        })
    }
}

fn parquet_failed(e: impl std::fmt::Display) -> KrishivError {
    internal(format!("writing a file of an AI index: {e}"))
}

/// Vectors are noise to a dictionary and to min/max; row groups end where the writer says.
fn properties() -> WriterProperties {
    WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        // A list's place names its row group: the writer must not start one by itself.
        .set_max_row_group_row_count(None)
        .build()
}

/// Writes `batch` as the file `name` of the build.
async fn store(
    folder: &Folder,
    build: &str,
    name: &str,
    batch: &RecordBatch,
) -> Result<StoredFile, KrishivError> {
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties()))
        .map_err(parquet_failed)?;
    writer.write(batch).map_err(parquet_failed)?;
    let bytes = writer.into_inner().map_err(parquet_failed)?;
    let mut sink = Sink::open(folder, build, name)?;
    sink.write(bytes).await?;
    sink.finish().await
}

/// Writes the codebook of `product`, and describes it and the files of its codes.
async fn codebook(
    folder: &Folder,
    build: &str,
    product: &ProductQuantizer,
    code_files: Vec<StoredFile>,
) -> Result<Pq, KrishivError> {
    let parts = product.code_len();
    let width = product.dim() / parts.max(1);
    let centroids = product.codebook().len() / product.dim().max(1);
    let (part, code): (Vec<i32>, Vec<i32>) = (0..length(parts)?)
        .flat_map(|part| (0..i32::try_from(centroids).unwrap_or(0)).map(move |code| (part, code)))
        .unzip();
    let batch = record(
        &pq::codebook_schema(width)?,
        vec![
            Arc::new(Int32Array::from(part)),
            Arc::new(Int32Array::from(code)),
            vectors(product.codebook().to_vec(), width)?,
        ],
    )?;
    let small = |n: usize| u32::try_from(n).map_err(|_| internal("too many codes".to_owned()));
    Ok(Pq {
        subspaces: small(parts)?,
        centroids: small(centroids)?,
        codebook: store(folder, build, "codebook", &batch).await?,
        code_files,
    })
}

/// `values` as vectors of `dim` numbers.
fn vectors(values: Vec<f32>, dim: usize) -> Result<ArrayRef, KrishivError> {
    let item = Arc::new(Field::new("item", ArrowType::Float32, false));
    let values = Arc::new(Float32Array::from(values));
    FixedSizeListArray::try_new(item, length(dim)?, values, None)
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| internal(format!("the vectors of an AI index: {e}")))
}

pub(super) fn vector_type(dim: usize) -> Result<ArrowType, KrishivError> {
    let item = Arc::new(Field::new("item", ArrowType::Float32, false));
    Ok(ArrowType::FixedSizeList(item, length(dim)?))
}

/// Where each list is: its file, its first row group and its rows.
struct Places {
    files: Vec<i32>,
    groups: Vec<i32>,
    rows: Vec<i64>,
}

impl Places {
    /// The rows of `centroids.parquet`.
    fn batch(self, centroids: &[f32], dim: usize) -> Result<RecordBatch, KrishivError> {
        let ids = (0..self.files.len())
            .map(length)
            .collect::<Result<Vec<_>, _>>()?;
        record(
            &schema([
                ("list_id", ArrowType::Int32),
                ("vector", vector_type(dim)?),
                ("list_file", ArrowType::Int32),
                ("row_group", ArrowType::Int32),
                ("rows", ArrowType::Int64),
            ]),
            vec![
                Arc::new(Int32Array::from(ids)),
                vectors(centroids.to_vec(), dim)?,
                Arc::new(Int32Array::from(self.files)),
                Arc::new(Int32Array::from(self.groups)),
                Arc::new(Int64Array::from(self.rows)),
            ],
        )
    }
}

/// The list file being written.
struct OpenFile {
    writer: ArrowWriter<Vec<u8>>,
    sink: Sink,
    /// Row groups ended so far.
    groups: i32,
}

/// Writes the codes of an `ivf_pq` index as `codes-<n>.parquet`, one file per list file.
struct CodeWriter {
    encoder: Encoder,
    schema: SchemaRef,
    open: Option<(ArrowWriter<Vec<u8>>, Sink)>,
    done: Vec<StoredFile>,
}

impl CodeWriter {
    fn start_file(
        &mut self,
        folder: &Folder,
        build: &str,
        file: usize,
    ) -> Result<(), KrishivError> {
        let writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&self.schema), Some(properties()))
            .map_err(parquet_failed)?;
        self.open = Some((writer, Sink::open(folder, build, &format!("codes-{file}"))?));
        Ok(())
    }

    /// Writes the codes of `values`, vectors of the list `list` whose list, file and position
    /// are `ids`.
    fn write(
        &mut self,
        list: usize,
        ids: &[ArrayRef; 3],
        values: Vec<f32>,
    ) -> Result<(), KrishivError> {
        let codes = self
            .encoder
            .encode(list, values)
            .ok_or_else(|| internal("a vector of an AI index has no code".to_owned()))?;
        let codes = codes.chunks_exact(self.encoder.product.code_len().max(1));
        let mut columns = ids.to_vec();
        columns.push(Arc::new(BinaryArray::from_iter_values(codes)));
        let batch = record(&self.schema, columns)?;
        let (writer, _) = self
            .open
            .as_mut()
            .ok_or_else(|| internal("the codes of an AI index have no file".to_owned()))?;
        writer.write(&batch).map_err(parquet_failed)
    }

    /// Ends the open row group once it is large enough.
    async fn end_group(&mut self) -> Result<(), KrishivError> {
        if let Some((writer, sink)) = &mut self.open
            && writer.in_progress_size() >= CODE_BLOCK_BYTES
        {
            writer.flush().map_err(parquet_failed)?;
            sink.write(std::mem::take(writer.inner_mut())).await?;
        }
        Ok(())
    }

    async fn end_file(&mut self) -> Result<(), KrishivError> {
        if let Some((writer, mut sink)) = self.open.take() {
            sink.write(writer.into_inner().map_err(parquet_failed)?)
                .await?;
            self.done.push(sink.finish().await?);
        }
        Ok(())
    }

    /// Bytes of the row group being filled and of the upload.
    fn held_bytes(&self) -> usize {
        self.open.as_ref().map_or(0, |(writer, sink)| {
            usize::try_from(sink.upload.held_bytes())
                .unwrap_or(usize::MAX)
                .saturating_add(writer.memory_size())
        })
    }
}

/// Writes rows sorted by list as `lists-<n>.parquet`, and their codes if the index has them.
struct ListWriter<'a> {
    folder: &'a Folder,
    build: &'a str,
    dim: usize,
    schema: SchemaRef,
    open: Option<OpenFile>,
    codes: Option<CodeWriter>,
    list: Option<i32>,
    /// Vector bytes in the row group being filled.
    pending: usize,
    done: Vec<StoredFile>,
    places: Places,
    /// The centroids, the open row group and the upload's parts.
    held: Reservation,
    base: usize,
}

impl<'a> ListWriter<'a> {
    fn new(
        folder: &'a Folder,
        build: &'a str,
        dim: usize,
        lists: usize,
        held: Reservation,
    ) -> Result<Self, KrishivError> {
        Ok(Self {
            folder,
            build,
            dim,
            schema: schema([
                ("list_id", ArrowType::Int32),
                ("file", ArrowType::Int32),
                ("pos", ArrowType::Int64),
                ("vector", vector_type(dim)?),
            ]),
            open: None,
            codes: None,
            list: None,
            pending: 0,
            done: Vec::new(),
            places: Places {
                files: vec![0; lists],
                groups: vec![0; lists],
                rows: vec![0; lists],
            },
            base: held.size().saturating_sub(UPLOAD_BYTES),
            held,
        })
    }

    /// Writes the code of every vector too.
    fn encode_with(&mut self, encoder: Encoder) {
        self.codes = Some(CodeWriter {
            encoder,
            schema: pq::code_schema(),
            open: None,
            done: Vec::new(),
        });
    }

    async fn write(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        let wrong = || internal("an AI index's rows came back in another shape".to_owned());
        let [lists, files, positions, bytes] = batch.columns() else {
            return Err(wrong());
        };
        let lists = lists.as_primitive_opt::<Int32Type>().ok_or_else(wrong)?;
        let bytes = binary(bytes)?;
        let row_bytes = self.dim.saturating_mul(4).max(1);
        let most = (CHUNK_BYTES / row_bytes).max(1);
        let mut start = 0;
        while start < batch.num_rows() {
            let list = lists.value(start);
            if self.list != Some(list) {
                self.start_list(list).await?;
            }
            let end = (start..batch.num_rows().min(start + most))
                .find(|i| lists.value(*i) != list)
                .unwrap_or(batch.num_rows().min(start + most));
            let rows = end - start;
            let mut values = Vec::with_capacity(rows * self.dim);
            for i in start..end {
                values.extend(floats(bytes.value(i)));
            }
            let at = usize::try_from(list).map_err(|_| wrong())?;
            let ids: [ArrayRef; 3] = [
                Arc::new(lists.slice(start, rows)),
                files.slice(start, rows),
                positions.slice(start, rows),
            ];
            if let Some(codes) = &mut self.codes {
                codes.write(at, &ids, values.clone())?;
            }
            let mut columns = ids.to_vec();
            columns.push(vectors(values, self.dim)?);
            let chunk = record(&self.schema, columns)?;
            let open = self.open.as_mut().ok_or_else(wrong)?;
            open.writer.write(&chunk).map_err(parquet_failed)?;
            self.pending += rows * row_bytes;
            let count = self.places.rows.get_mut(at).ok_or_else(wrong)?;
            *count += i64::from(length(rows)?);
            if self.pending >= BLOCK_BYTES {
                self.end_group().await?;
            }
            start = end;
        }
        Ok(())
    }

    /// Ends the list before `list` and notes where `list` starts.
    async fn start_list(&mut self, list: i32) -> Result<(), KrishivError> {
        self.end_group().await?;
        if self
            .open
            .as_ref()
            .is_some_and(|f| f.groups >= GROUPS_PER_FILE)
        {
            self.end_file().await?;
        }
        let file = self.done.len();
        if self.open.is_none() {
            self.open = Some(OpenFile {
                writer: ArrowWriter::try_new(
                    Vec::new(),
                    Arc::clone(&self.schema),
                    Some(properties()),
                )
                .map_err(parquet_failed)?,
                sink: Sink::open(self.folder, self.build, &format!("lists-{file}"))?,
                groups: 0,
            });
            if let Some(codes) = &mut self.codes {
                codes.start_file(self.folder, self.build, file)?;
            }
        }
        let group = self.open.as_ref().map_or(0, |f| f.groups);
        let place = usize::try_from(list)
            .ok()
            .filter(|at| *at < self.places.files.len())
            .ok_or_else(|| internal(format!("list {list} of an AI index has no centroid")))?;
        self.places.files[place] = length(file)?;
        self.places.groups[place] = group;
        self.list = Some(list);
        Ok(())
    }

    /// Ends the open row group, if it has rows, and hands its bytes to the upload.
    async fn end_group(&mut self) -> Result<(), KrishivError> {
        let Some(open) = self.open.as_mut().filter(|_| self.pending > 0) else {
            return Ok(());
        };
        open.writer.flush().map_err(parquet_failed)?;
        open.groups += 1;
        self.pending = 0;
        let bytes = std::mem::take(open.writer.inner_mut());
        open.sink.write(bytes).await?;
        let mut coded = 0;
        if let Some(codes) = &mut self.codes {
            codes.end_group().await?;
            coded = codes.held_bytes();
        }
        // The uploads' own bytes follow what they hold now.
        // A part the store has taken stays counted until it is waited for.
        let upload = |sink: &Sink| usize::try_from(sink.upload.held_bytes()).unwrap_or(usize::MAX);
        if upload(&open.sink) > UPLOAD_BYTES {
            open.sink.upload.wait_idle().await?;
        }
        let uploads = upload(&open.sink).saturating_add(coded);
        let want = self.base.saturating_add(uploads.max(UPLOAD_BYTES));
        let now = self.held.size();
        if want > now {
            self.held.grow(want - now).await?;
        } else {
            self.held.shrink(now - want);
        }
        Ok(())
    }

    async fn end_file(&mut self) -> Result<(), KrishivError> {
        if let Some(mut open) = self.open.take() {
            let bytes = open.writer.into_inner().map_err(parquet_failed)?;
            open.sink.write(bytes).await?;
            self.done.push(open.sink.finish().await?);
        }
        if let Some(codes) = &mut self.codes {
            codes.end_file().await?;
        }
        Ok(())
    }

    /// The list files, the files of their codes, and where each list lies.
    async fn finish(mut self) -> Result<(Vec<StoredFile>, Vec<StoredFile>, Places), KrishivError> {
        self.end_group().await?;
        self.end_file().await?;
        let codes = self.codes.map(|c| c.done).unwrap_or_default();
        Ok((self.done, codes, self.places))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_are_the_root_rounded_up() {
        assert_eq!(
            [0, 1, 2, 4, 5, 100_000].map(list_count),
            [0, 1, 2, 2, 3, 317]
        );
    }

    #[test]
    fn a_place_hash_depends_on_the_file_and_the_position() {
        assert_eq!(place_hash(1, 2), place_hash(1, 2));
        assert_ne!(place_hash(1, 2), place_hash(2, 1));
        assert_ne!(place_hash(0, 0), place_hash(0, 1));
    }

    #[test]
    fn a_vector_without_a_score_is_left_out() {
        let v = |values, nulls| Vector { values, nulls };
        assert!(!v(&[0.0, 0.0], false).scored(Metric::Cosine));
        assert!(v(&[0.0, 0.0], false).scored(Metric::L2));
        assert!(v(&[f32::NAN], false).scored(Metric::Cosine));
        assert!(!v(&[1.0], true).scored(Metric::InnerProduct));
        assert!(!v(&[], false).scored(Metric::L2));
    }

    #[test]
    fn bytes_give_the_same_floats() {
        let mut placed = Placed::default();
        placed.push(0, 0, &[1.5, -0.0, f32::MIN_POSITIVE]);
        let back: Vec<f32> = floats(&placed.vectors[0]).collect();
        assert_eq!(back, [1.5, -0.0, f32::MIN_POSITIVE]);
    }
}
