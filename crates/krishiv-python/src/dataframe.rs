// SPDX-License-Identifier: Apache-2.0
//! `krishiv._native.DataFrame` and `GroupedData`: immutable handles on
//! `krishiv-session`'s builders. Transformations only build plans; `schema`
//! analyzes (no execution).

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::StreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_connect_server::execute::arrow::spark_batch;
use krishiv_session::{DataFrame, GroupedData, JoinType, Session};
use krishiv_types::DataType;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::column::PyColumn;
use crate::errors::{block_on, to_py};
use crate::stream::{ArrowStream, QueryReader};

/// `(name, type JSON, nullable, metadata JSON)` of one column.
type SchemaJsonField = (String, String, bool, Option<String>);

/// A lazily evaluated query.
#[pyclass(name = "DataFrame", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub struct PyDataFrame {
    pub(crate) inner: DataFrame,
    /// Session tables this DataFrame's plan reads that it owns: dropped when
    /// the last DataFrame derived from them is.
    pub(crate) owned: Vec<Arc<OwnedTable>>,
}

/// `krishiv._native.Observation`: the handle of `DataFrame.observe` (P3-T084).
#[pyclass(name = "Observation", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub struct PyObservation {
    inner: krishiv_session::Observation,
}

#[pymethods]
impl PyObservation {
    /// An observation named `name`, or by a fresh unique name.
    #[new]
    #[pyo3(signature = (name=None))]
    fn new(py: Python<'_>, name: Option<&str>) -> PyResult<Self> {
        let inner = match name {
            Some(n) => krishiv_session::Observation::named(n).map_err(|e| to_py(py, &e))?,
            None => krishiv_session::Observation::new(),
        };
        Ok(Self { inner })
    }

    /// The name keying the metrics.
    #[getter]
    fn name(&self) -> String {
        self.inner.name().to_owned()
    }

    /// The one-row metrics, as a stream: blocks (the GIL released) until
    /// the first action on the observed frame has finished.
    fn get(&self, py: Python<'_>) -> PyResult<ArrowStream> {
        let obs = self.inner.clone();
        let batch = py.detach(|| obs.get()).map_err(|e| to_py(py, &e))?;
        let schema = batch.schema();
        let reader = arrow_array::RecordBatchIterator::new([Ok(batch)], schema);
        Ok(ArrowStream::new(Box::new(reader)))
    }
}

/// A temporary table dropped from its session when the last holder goes.
#[derive(Debug)]
pub(crate) enum OwnedTable {
    /// A temporary table, dropped with what was cached over it.
    Table { session: Box<Session>, name: String },
    /// A Python data source's load. What was cached over it stays until `unpersist` or `clearCache`,
    /// as a cached plan does in Spark.
    Source {
        _guard: krishiv_session::SourceGuard,
    },
}

impl OwnedTable {
    pub(crate) fn new(session: Session, name: String) -> Arc<Self> {
        Arc::new(Self::Table {
            session: Box::new(session),
            name,
        })
    }

    pub(crate) fn source(guard: krishiv_session::SourceGuard) -> Arc<Self> {
        Arc::new(Self::Source { _guard: guard })
    }
}

impl Drop for OwnedTable {
    fn drop(&mut self) {
        if let Self::Table { session, name } = self {
            // Whether it still existed does not matter.
            let _ = session.drop_temp_view(name);
        }
    }
}

impl PyDataFrame {
    /// A DataFrame that owns no tables.
    pub(crate) fn new(inner: DataFrame) -> Self {
        Self {
            inner,
            owned: Vec::new(),
        }
    }

    /// `inner`, derived from this DataFrame: it keeps the tables alive.
    fn derive_with(&self, inner: DataFrame, other: &Self) -> Self {
        let mut owned = self.owned.clone();
        owned.extend(other.owned.iter().cloned());
        Self { inner, owned }
    }

    fn derive(&self, inner: DataFrame) -> Self {
        Self {
            inner,
            owned: self.owned.clone(),
        }
    }

    /// The frame to make a subquery column of: the column keeps this frame's tables alive.
    pub(crate) fn as_subquery(&self) -> DataFrame {
        let owned = self.owned.iter().cloned();
        let owned = owned.map(|t| -> Arc<dyn std::any::Any + Send + Sync> { t });
        self.inner.clone().keeping(owned)
    }
}

/// A clause of [`PyDataFrame::merge_into`]: kind, condition, action, assignments.
type PyMergeClause = (String, Option<PyColumn>, String, Vec<(String, PyColumn)>);

fn columns(cols: Vec<PyColumn>) -> impl Iterator<Item = krishiv_session::Column> {
    cols.into_iter().map(|c| c.inner)
}

fn join_type(how: &str) -> PyResult<JoinType> {
    Ok(match how {
        "inner" => JoinType::Inner,
        "left" | "leftouter" | "left_outer" => JoinType::LeftOuter,
        "right" | "rightouter" | "right_outer" => JoinType::RightOuter,
        "full" | "outer" | "fullouter" | "full_outer" => JoinType::FullOuter,
        "semi" | "leftsemi" | "left_semi" => JoinType::LeftSemi,
        "anti" | "leftanti" | "left_anti" => JoinType::LeftAnti,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown join type {other:?}"
            )));
        }
    })
}

impl PyDataFrame {
    /// The body of `execute`: every batch passes through `shape`.
    fn execute_shaped(
        &self,
        py: Python<'_>,
        shape: impl Fn(RecordBatch) -> Result<RecordBatch, KrishivError> + Send + 'static,
    ) -> PyResult<ArrowStream> {
        let df = self.inner.clone();
        let (schema, first, stream) = block_on(py, async move {
            let analyzed = df.schema_boxed().await?;
            // An empty result has no batch: its schema is the shaped analyzed one.
            let analyzed = shape(RecordBatch::new_empty(analyzed))?.schema();
            let mut stream = df
                .execute_stream_boxed()
                .await?
                .map(move |batch| batch.and_then(&shape))
                .boxed();
            // The operators' output types (not the analysis') are the data's
            // schema; an empty result has no batch and takes the analysis'.
            let first = stream.next().await.transpose()?;
            let schema = first.as_ref().map_or(analyzed, RecordBatch::schema);
            Ok((schema, first, stream))
        })?;
        // Each later batch is awaited with the same signal check as the first: a Ctrl-C ends the
        // query and `check_error` raises its `KeyboardInterrupt` (NB-1).
        let raised = crate::stream::InterruptSlot::default();
        let hook = {
            let raised = std::sync::Arc::clone(&raised);
            let hook: crate::stream::Interrupt = std::sync::Arc::new(move || {
                Python::attach(|py| match py.check_signals() {
                    Ok(()) => false,
                    Err(e) => {
                        if let Ok(mut slot) = raised.lock() {
                            *slot = Some(e);
                        }
                        // `check_signals` consumed the signal. A consumer that never calls `check_error`
                        // (`pa.table(df)`, Polars, DuckDB over `__arrow_c_stream__`) would turn the cancelled
                        // stream into its own `Exception` and swallow the Ctrl-C, so the signal is re-armed:
                        // Python raises `KeyboardInterrupt` at its next check. `check_error` consumes it again.
                        crate::stream::rearm_interrupt();
                        true
                    }
                })
            });
            hook
        };
        let reader = QueryReader::new(schema, first, stream).with_interrupt(hook);
        let slot = reader.error_slot();
        // A consumer reading with the GIL held must not block the Python
        // UDF calls the query waits on (design P2-T059 §2.5).
        Ok(
            ArrowStream::new(Box::new(crate::stream::Detaching::new(reader)))
                .with_error_slot(slot)
                .with_interrupt_slot(raised),
        )
    }
}

#[pymethods]
impl PyDataFrame {
    fn select(&self, cols: Vec<PyColumn>) -> Self {
        self.derive(self.inner.select(columns(cols)))
    }

    /// `SELECT` of SQL expression strings (PySpark's `selectExpr`): each
    /// string holds one expression with an optional alias, parsed with
    /// the session's parser options. Parse errors fail here; resolution
    /// errors fail at the first action.
    fn select_expr(&self, py: Python<'_>, exprs: Vec<String>) -> PyResult<Self> {
        let inner = self.inner.select_expr(exprs).map_err(|e| to_py(py, &e))?;
        Ok(self.derive(inner))
    }

    fn filter(&self, condition: &PyColumn) -> Self {
        self.derive(self.inner.filter(condition.inner.clone()))
    }

    /// Rows where the SQL expression `condition` is true (PySpark's
    /// `filter(str)` and `where(str)`), parsed with the session's parser
    /// options.
    fn filter_expr(&self, py: Python<'_>, condition: &str) -> PyResult<Self> {
        let inner = self
            .inner
            .filter_expr(condition)
            .map_err(|e| to_py(py, &e))?;
        Ok(self.derive(inner))
    }

    fn with_column(&self, name: &str, value: &PyColumn) -> Self {
        self.derive(self.inner.with_column(name, value.inner.clone()))
    }

    /// `name` with the JSON object `metadata` as its metadata (`DataFrame.withMetadata`).
    fn with_metadata(&self, py: Python<'_>, name: &str, metadata: &str) -> PyResult<Self> {
        let metadata = krishiv_types::parse_metadata(metadata).map_err(|e| to_py(py, &e))?;
        Ok(self.derive(self.inner.with_metadata(name, metadata)))
    }

    fn group_by(&self, cols: Vec<PyColumn>) -> PyGroupedData {
        PyGroupedData {
            inner: self.inner.group_by(columns(cols)),
            owned: self.owned.clone(),
        }
    }

    /// The rollup of `cols`, for `GroupedData.agg` (`DataFrame.rollup`).
    fn rollup(&self, cols: Vec<PyColumn>) -> PyGroupedData {
        PyGroupedData {
            inner: self.inner.rollup(columns(cols)),
            owned: self.owned.clone(),
        }
    }

    /// The cube of `cols`, for `GroupedData.agg` (`DataFrame.cube`).
    fn cube(&self, cols: Vec<PyColumn>) -> PyGroupedData {
        PyGroupedData {
            inner: self.inner.cube(columns(cols)),
            owned: self.owned.clone(),
        }
    }

    /// The grouping `sets` over `keys`, for `GroupedData.agg` (`DataFrame.groupingSets`).
    fn grouping_sets(&self, sets: Vec<Vec<PyColumn>>, keys: Vec<PyColumn>) -> PyGroupedData {
        PyGroupedData {
            inner: self.inner.grouping_sets(
                sets.into_iter()
                    .map(columns)
                    .map(Iterator::collect::<Vec<_>>),
                columns(keys),
            ),
            owned: self.owned.clone(),
        }
    }

    fn agg(&self, cols: Vec<PyColumn>) -> Self {
        self.derive(self.inner.agg(columns(cols)))
    }

    /// `mapInPandas` / `mapInArrow` with the relation UDF `udf`.
    fn map_in_python(
        &self,
        py: Python<'_>,
        udf: &crate::udf::PyAnonymousUdf,
        barrier: bool,
    ) -> PyResult<Self> {
        self.inner
            .map_in_python(udf.def(), udf.version(), barrier)
            .map(|df| self.derive(df))
            .map_err(|e| crate::errors::to_py(py, &e))
    }

    /// `groupBy(left_keys).cogroup(other.groupBy(right_keys)).applyInPandas` / `applyInArrow`.
    fn cogroup_apply_in_python(
        &self,
        py: Python<'_>,
        other: &Self,
        left_keys: Vec<PyColumn>,
        right_keys: Vec<PyColumn>,
        udf: &crate::udf::PyAnonymousUdf,
    ) -> PyResult<Self> {
        self.inner
            .cogroup_apply_in_python(
                &other.inner,
                columns(left_keys),
                columns(right_keys),
                udf.def(),
                udf.version(),
            )
            .map(|df| self.derive_with(df, other))
            .map_err(|e| crate::errors::to_py(py, &e))
    }

    /// Joins `other` on the condition `on`, or on the shared columns `using`;
    /// `how` is a Spark join type, `cross` (no condition) a cross join.
    #[pyo3(signature = (other, on=None, using=None, how="inner"))]
    fn join(
        &self,
        other: &Self,
        on: Option<&PyColumn>,
        using: Option<Vec<String>>,
        how: &str,
    ) -> PyResult<Self> {
        if how == "cross" {
            if on.is_some() || using.is_some() {
                return Err(PyValueError::new_err("a cross join takes no condition"));
            }
            return Ok(self.derive_with(self.inner.cross_join(&other.inner), other));
        }
        let how = join_type(how)?;
        let inner = match (on, using) {
            (Some(c), None) => self.inner.join(&other.inner, c.inner.clone(), how),
            (None, Some(names)) => {
                self.inner
                    .join_using(&other.inner, names.iter().map(String::as_str), how)
            }
            _ => {
                return Err(PyValueError::new_err(
                    "a join takes either a condition or column names",
                ));
            }
        };
        Ok(self.derive_with(inner, other))
    }

    /// `lateralJoin`: `other` reads this frame's columns; `outer` keeps rows without a match.
    #[pyo3(signature = (other, on=None, outer=false))]
    fn lateral_join(&self, other: &Self, on: Option<&PyColumn>, outer: bool) -> Self {
        let on = on.map(|c| c.inner.clone());
        self.derive_with(self.inner.lateral_join(&other.inner, on, outer), other)
    }

    /// `nearestByJoin`: the `num_results` rows of `other` nearest to each row by `ranking`.
    #[expect(clippy::too_many_arguments, reason = "PySpark's arguments")]
    fn nearest_by_join(
        &self,
        py: Python<'_>,
        other: &Self,
        ranking: &PyColumn,
        num_results: i32,
        mode: &str,
        direction: &str,
        join_type: &str,
    ) -> PyResult<Self> {
        let inner = self
            .inner
            .nearest_by_join(
                &other.inner,
                ranking.inner.clone(),
                num_results,
                mode,
                direction,
                join_type,
            )
            .map_err(|e| to_py(py, &e))?;
        Ok(self.derive_with(inner, other))
    }

    /// `zip`: the columns of `other` beside this frame's.
    fn zip(&self, other: &Self) -> Self {
        self.derive_with(self.inner.zip(&other.inner), other)
    }

    /// `scalar`: this frame as a one-value subquery.
    fn scalar(&self, py: Python<'_>) -> PyResult<PyColumn> {
        let column = self.as_subquery().scalar();
        column.map(PyColumn::wrap).map_err(|e| to_py(py, &e))
    }

    /// `exists`: whether this frame has a row, as a condition.
    fn exists(&self, py: Python<'_>) -> PyResult<PyColumn> {
        let column = self.as_subquery().exists();
        column.map(PyColumn::wrap).map_err(|e| to_py(py, &e))
    }

    fn order_by(&self, cols: Vec<PyColumn>) -> Self {
        self.derive(self.inner.order_by(columns(cols)))
    }

    /// Observes `metrics` under `observation` (PySpark's `observe`).
    fn observe(
        &self,
        py: Python<'_>,
        observation: &PyObservation,
        metrics: Vec<PyColumn>,
    ) -> PyResult<Self> {
        let inner = self
            .inner
            .observe(&observation.inner, columns(metrics))
            .map_err(|e| to_py(py, &e))?;
        Ok(self.derive(inner))
    }

    fn sort_within_partitions(&self, cols: Vec<PyColumn>) -> Self {
        self.derive(self.inner.sort_within_partitions(columns(cols)))
    }

    fn limit(&self, n: i32) -> Self {
        self.derive(self.inner.limit(n))
    }

    fn offset(&self, n: i32) -> Self {
        self.derive(self.inner.offset(n))
    }

    fn distinct(&self) -> Self {
        self.derive(self.inner.distinct())
    }

    /// One row per value of the columns `subset`; empty only for a streaming frame.
    fn drop_duplicates(&self, subset: Vec<String>) -> Self {
        self.derive(if subset.is_empty() {
            self.inner.drop_duplicates_by_nothing(false)
        } else {
            self.inner.drop_duplicates(subset)
        })
    }

    /// `dropDuplicatesWithinWatermark`; `None` compares whole rows, an empty `subset` nothing.
    fn drop_duplicates_within_watermark(&self, subset: Option<Vec<String>>) -> Self {
        self.derive(match subset {
            Some(names) if names.is_empty() => self.inner.drop_duplicates_by_nothing(true),
            names => (self.inner).drop_duplicates_within_watermark(names.unwrap_or_default()),
        })
    }

    fn union(&self, other: &Self) -> Self {
        self.derive_with(self.inner.union(&other.inner), other)
    }

    fn union_by_name(&self, other: &Self, allow_missing_columns: bool) -> Self {
        self.derive_with(
            self.inner
                .union_by_name(&other.inner, allow_missing_columns),
            other,
        )
    }

    fn intersect(&self, other: &Self) -> Self {
        self.derive_with(self.inner.intersect(&other.inner), other)
    }

    fn intersect_all(&self, other: &Self) -> Self {
        self.derive_with(self.inner.intersect_all(&other.inner), other)
    }

    fn except_all(&self, other: &Self) -> Self {
        self.derive_with(self.inner.except_all(&other.inner), other)
    }

    fn subtract(&self, other: &Self) -> Self {
        self.derive_with(self.inner.subtract(&other.inner), other)
    }

    fn hint(&self, name: &str, params: Vec<PyColumn>) -> Self {
        self.derive(self.inner.hint(name, params.into_iter().map(|c| c.inner)))
    }

    /// Marks the event-time column of a streaming frame. A delay or a column
    /// name that does not parse fails here, an unknown column at analysis.
    fn with_watermark(&self, py: Python<'_>, event_time: &str, delay: &str) -> PyResult<Self> {
        let inner = self
            .inner
            .with_watermark(event_time, delay)
            .map_err(|e| to_py(py, &e))?;
        Ok(self.derive(inner))
    }

    fn to_df(&self, names: Vec<String>) -> Self {
        self.derive(self.inner.to_df(names))
    }

    fn unpivot(
        &self,
        ids: Vec<PyColumn>,
        values: Vec<(String, PyColumn)>,
        variable: &str,
        value: &str,
    ) -> Self {
        self.derive(self.inner.unpivot(
            ids.into_iter().map(|c| c.inner),
            values.into_iter().map(|(label, c)| (label, c.inner)),
            variable,
            value,
        ))
    }

    /// Caches this frame's rows in memory (PySpark's `cache`): the next
    /// action materializes the plan into the session's relation cache.
    fn cache(&self) -> Self {
        self.derive(self.inner.cache())
    }

    /// Caches this frame's rows at the level (PySpark's `persist`): every
    /// level maps to memory for now (disk levels spill there later).
    fn persist(
        &self,
        use_disk: bool,
        use_memory: bool,
        use_offheap: bool,
        deserialized: bool,
        replication: i32,
    ) -> Self {
        self.derive(self.inner.persist(krishiv_session::StorageLevel {
            use_disk,
            use_memory,
            use_off_heap: use_offheap,
            deserialized,
            replication,
        }))
    }

    /// Drops this frame's cached snapshot, if any (PySpark's `unpersist`).
    #[pyo3(signature = (blocking=false))]
    fn unpersist(&self, py: Python<'_>, blocking: bool) -> PyResult<Self> {
        let _ = blocking;
        let df = self.inner.clone();
        let inner = block_on(py, async move { df.unpersist().await })?;
        Ok(self.derive(inner))
    }

    /// A reliable checkpoint (PySpark's `checkpoint`): the rows are fixed now (`eager`) or at the
    /// result's first action, and the result does not see later changes to the sources.
    #[pyo3(signature = (eager=true))]
    fn checkpoint(&self, py: Python<'_>, eager: bool) -> PyResult<Self> {
        let df = self.inner.clone();
        let inner = block_on(py, async move { df.checkpoint(eager).await })?;
        Ok(self.derive(inner))
    }

    /// A local checkpoint (PySpark's `localCheckpoint`): as `checkpoint`, held by the session, no
    /// directory needed. The storage level is `(use_disk, use_memory, use_offheap, deserialized,
    /// replication)`, accepted as PySpark takes it.
    #[pyo3(signature = (eager=true, level=None))]
    fn local_checkpoint(
        &self,
        py: Python<'_>,
        eager: bool,
        level: Option<(bool, bool, bool, bool, i32)>,
    ) -> PyResult<Self> {
        let level = level.map(
            |(use_disk, use_memory, use_off_heap, deserialized, replication)| {
                krishiv_session::StorageLevel {
                    use_disk,
                    use_memory,
                    use_off_heap,
                    deserialized,
                    replication,
                }
            },
        );
        let df = self.inner.clone();
        let inner = block_on(py, async move { df.local_checkpoint(eager, level).await })?;
        Ok(self.derive(inner))
    }

    /// The URIs of the files this frame reads, each once.
    fn input_files(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let df = self.inner.clone();
        block_on(py, async move { df.input_files().await })
    }

    /// Whether this frame's plan is cached now.
    fn is_cached(&self, py: Python<'_>) -> PyResult<bool> {
        let df = self.inner.clone();
        block_on(py, async move { df.is_cached().await })
    }

    /// The effective storage level of this frame's plan: `(use_disk, use_memory, use_off_heap,
    /// deserialized, replication)`, all false and 1 when it is not cached.
    fn storage_level(&self, py: Python<'_>) -> PyResult<(bool, bool, bool, bool, i32)> {
        let df = self.inner.clone();
        let level = block_on(py, async move { df.storage_level().await })?;
        Ok((
            level.use_disk,
            level.use_memory,
            level.use_off_heap,
            level.deserialized,
            level.replication,
        ))
    }

    fn alias(&self, alias: &str) -> Self {
        self.derive(self.inner.alias(alias))
    }

    /// The column `name` of this DataFrame (`df["name"]`).
    fn col(&self, name: &str) -> PyColumn {
        PyColumn {
            inner: self.inner.col(name),
        }
    }

    /// The metadata column `name` of this DataFrame (`DataFrame.metadataColumn`).
    fn metadata_column(&self, name: &str) -> PyColumn {
        PyColumn {
            inner: self.inner.metadata_column(name),
        }
    }

    /// Runs the query (the GIL released) and returns its result as a one-shot
    /// `ArrowStream`; the batches are computed as the consumer reads them.
    /// Releasing the stream cancels the query.
    fn execute(&self, py: Python<'_>) -> PyResult<ArrowStream> {
        self.execute_shaped(py, Ok)
    }

    /// [`Self::execute`] with each batch in the Arrow shapes a server sends (`spark_batch`,
    /// timestamps in `time_zone`), for the `krishiv.dbapi` embedded backend.
    #[pyo3(signature = (time_zone=None))]
    fn execute_spark(&self, py: Python<'_>, time_zone: Option<&str>) -> PyResult<ArrowStream> {
        let time_zone: Option<Arc<str>> = time_zone.map(Arc::from);
        self.execute_shaped(py, move |batch| spark_batch(&batch, time_zone.as_ref()))
    }

    /// The number of result rows (executes the query, the GIL released).
    fn count(&self, py: Python<'_>) -> PyResult<u64> {
        let df = self.inner.clone();
        block_on(py, async move { df.count().await })
    }

    /// Writes the rows to `path` in `format` with `mode` (PySpark's
    /// `DataFrameWriter.save` collected as one call). The mapping from the
    /// facade's collected writer state to [`DataFrameWriter`] lives here,
    /// in `krishiv-session`, not in the facade.
    #[pyo3(signature = (format, mode, path, options=None, partition_by=None, bucket_by=None, sort_by=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "one bridge call carrying the whole writer state"
    )]
    fn write(
        &self,
        py: Python<'_>,
        format: &str,
        mode: &str,
        path: &str,
        options: Option<Vec<(String, String)>>,
        partition_by: Option<Vec<String>>,
        bucket_by: Option<(i32, Vec<String>)>,
        sort_by: Option<Vec<String>>,
    ) -> PyResult<()> {
        let df = self.inner.clone();
        let (format, mode, path) = (format.to_owned(), mode.to_owned(), path.to_owned());
        let options = options.unwrap_or_default();
        let partition_by = partition_by.unwrap_or_default();
        block_on(py, async move {
            df.write_to_with(
                &format,
                &mode,
                &path,
                options,
                partition_by,
                bucket_by,
                sort_by,
            )
            .await
        })
    }

    /// Writes the rows to the table `table` (PySpark's `saveAsTable`, or
    /// `insertInto` when `insert_into` is set) with the collected writer state.
    /// The mapping lives in `krishiv-session`, not in the facade.
    #[pyo3(signature = (insert_into, table, format, mode, options=None, partition_by=None, bucket_by=None, sort_by=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "one bridge call carrying the whole writer state"
    )]
    fn write_table(
        &self,
        py: Python<'_>,
        insert_into: bool,
        table: &str,
        format: Option<&str>,
        mode: &str,
        options: Option<Vec<(String, String)>>,
        partition_by: Option<Vec<String>>,
        bucket_by: Option<(i32, Vec<String>)>,
        sort_by: Option<Vec<String>>,
    ) -> PyResult<()> {
        let df = self.inner.clone();
        let (table, format, mode) = (table.to_owned(), format.map(str::to_owned), mode.to_owned());
        let options = options.unwrap_or_default();
        let partition_by = partition_by.unwrap_or_default();
        block_on(py, async move {
            Box::pin(df.write_table_with(
                insert_into,
                &table,
                format.as_deref(),
                &mode,
                options,
                partition_by,
                bucket_by,
                sort_by,
            ))
            .await
        })
    }

    /// Runs a collected `writeTo` request in one call (PySpark's
    /// `DataFrameWriterV2` terminal actions): the table, the builder state
    /// and the terminal `mode` (`create`, `replace`, `createOrReplace`,
    /// `append`, `overwrite`, `overwritePartitions`) with the overwrite
    /// `condition`, if given. The mapping lives here, in
    /// `krishiv-session`, not in the facade.
    #[pyo3(signature = (table, mode, provider=None, options=None, properties=None, partitioned_by=None, cluster_by=None, condition=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "one bridge call carrying the whole writer state"
    )]
    fn write_to_table(
        &self,
        py: Python<'_>,
        table: String,
        mode: &str,
        provider: Option<String>,
        options: Option<Vec<(String, String)>>,
        properties: Option<Vec<(String, String)>>,
        partitioned_by: Option<Vec<String>>,
        cluster_by: Option<Vec<String>>,
        condition: Option<String>,
    ) -> PyResult<()> {
        let df = self.inner.clone();
        block_on(py, async move {
            df.write_to_table_with(
                &table,
                provider,
                options.unwrap_or_default(),
                properties.unwrap_or_default(),
                partitioned_by.unwrap_or_default(),
                cluster_by.unwrap_or_default(),
                mode,
                condition,
            )
            .await
        })
    }

    /// Runs a collected `mergeInto` in one call (PySpark's `MergeIntoWriter`):
    /// each clause is its kind (`matched`, `notMatched`, `notMatchedBySource`),
    /// condition, action (`update`, `updateAll`, `delete`, `insert`,
    /// `insertAll`) and assignments, in the order they were added.
    fn merge_into(
        &self,
        py: Python<'_>,
        table: String,
        condition: &PyColumn,
        clauses: Vec<PyMergeClause>,
        schema_evolution: bool,
    ) -> PyResult<()> {
        let df = self.inner.clone();
        let condition = condition.inner.clone();
        let clauses = clauses
            .into_iter()
            .map(|(kind, condition, action, assignments)| {
                let assignments = assignments
                    .into_iter()
                    .map(|(name, value)| (name, value.inner));
                (
                    kind,
                    condition.map(|c| c.inner),
                    action,
                    assignments.collect(),
                )
            })
            .collect();
        block_on(py, async move {
            df.merge_into_with(&table, condition, clauses, schema_evolution)
                .await
        })
    }

    /// The text (or, with `json`, the JSON document) of explain `mode`:
    /// Spark's `simple`, `extended`, `codegen`, `cost`, `formatted`, or
    /// Krishiv's `analyze` (runs the query) and `verbose`. JSON exists for
    /// `analyze` and `verbose` only.
    #[pyo3(signature = (mode, json=false))]
    fn explain(&self, py: Python<'_>, mode: &str, json: bool) -> PyResult<String> {
        use krishiv_session::{ExplainMode, TextOptions};
        let spark = match mode {
            "simple" => Some(ExplainMode::Simple),
            "extended" => Some(ExplainMode::Extended),
            "codegen" => Some(ExplainMode::Codegen),
            "cost" => Some(ExplainMode::Cost),
            "formatted" => Some(ExplainMode::Formatted),
            "analyze" | "verbose" => None,
            other => {
                return Err(PyValueError::new_err(format!(
                    "Unknown explain mode: {other}"
                )));
            }
        };
        if json && spark.is_some() {
            return Err(PyValueError::new_err(format!(
                "explain mode {mode} has no JSON form (analyze and verbose have)"
            )));
        }
        let df = self.inner.clone();
        match (spark, mode) {
            (Some(m), _) => block_on(py, async move { df.explain(m).await }),
            (None, "analyze") => {
                let p = block_on(py, async move { df.explain_analyze().await })?;
                Ok(if json {
                    p.to_json()
                } else {
                    p.to_text(TextOptions::default())
                })
            }
            _ => {
                let v = block_on(py, async move { df.explain_verbose().await })?;
                Ok(if json { v.to_json() } else { v.to_text() })
            }
        }
    }

    /// Registers this DataFrame as the temporary view `name`.
    fn create_or_replace_temp_view(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let (df, name) = (self.inner.clone(), name.to_owned());
        block_on(
            py,
            async move { df.create_or_replace_temp_view(&name).await },
        )
    }

    /// Registers this DataFrame as the temporary view `name`, failing when one exists.
    fn create_temp_view(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let (df, name) = (self.inner.clone(), name.to_owned());
        block_on(py, async move { df.create_temp_view(&name).await })
    }

    /// Registers this DataFrame as the global temporary view `global_temp.name`; `replace` says whether
    /// one of that name may be replaced.
    fn create_global_temp_view(&self, py: Python<'_>, name: &str, replace: bool) -> PyResult<()> {
        let (df, name) = (self.inner.clone(), name.to_owned());
        block_on(py, async move {
            if replace {
                df.create_or_replace_global_temp_view(&name).await
            } else {
                df.create_global_temp_view(&name).await
            }
        })
    }

    /// `(name, Spark JSON type, nullable, metadata JSON)` per column, by analysis. The JSON form
    /// keeps every nested field name and field exactly (the simple string does not quote names);
    /// the metadata is `None` when the column has none.
    fn schema_json(&self, py: Python<'_>) -> PyResult<Vec<SchemaJsonField>> {
        let df = self.inner.clone();
        let schema = block_on(py, async move { df.schema_with_metadata().await })?;
        schema
            .fields()
            .iter()
            .map(|f| {
                let data_type = DataType::from_arrow_field(f).map_err(|e| to_py(py, &e))?;
                let metadata = f.metadata().get(krishiv_types::arrow::SPARK_METADATA_KEY);
                Ok((
                    f.name().clone(),
                    data_type.json(),
                    f.is_nullable(),
                    metadata.cloned(),
                ))
            })
            .collect()
    }

    /// `(name, Spark simple type string, nullable)` per column, by analysis.
    fn schema(&self, py: Python<'_>) -> PyResult<Vec<(String, String, bool)>> {
        let df = self.inner.clone();
        let schema = block_on(py, async move { df.schema_boxed().await })?;
        schema
            .fields()
            .iter()
            .map(|f| {
                let data_type = DataType::from_arrow_field(f).map_err(|e| to_py(py, &e))?;
                Ok((f.name().clone(), data_type.simple_string(), f.is_nullable()))
            })
            .collect()
    }
}

/// A DataFrame grouped by key columns.
#[pyclass(name = "GroupedData", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub struct PyGroupedData {
    inner: GroupedData,
    owned: Vec<Arc<OwnedTable>>,
}

impl PyGroupedData {
    fn applied(
        &self,
        py: Python<'_>,
        applied: Result<krishiv_session::DataFrame, krishiv_common::error::KrishivError>,
    ) -> PyResult<PyDataFrame> {
        applied
            .map(|inner| PyDataFrame {
                inner,
                owned: self.owned.clone(),
            })
            .map_err(|e| crate::errors::to_py(py, &e))
    }
}

#[pymethods]
impl PyGroupedData {
    /// Pivots on `col` with literal `values`: the next `agg` gives one column per value.
    fn pivot(&self, col: PyColumn, values: Vec<PyColumn>) -> PyGroupedData {
        PyGroupedData {
            inner: self
                .inner
                .pivot(col.inner, values.into_iter().map(|c| c.inner)),
            owned: self.owned.clone(),
        }
    }

    fn agg(&self, cols: Vec<PyColumn>) -> PyDataFrame {
        PyDataFrame {
            inner: self.inner.agg(columns(cols)),
            owned: self.owned.clone(),
        }
    }

    /// `applyInPandas` / `applyInArrow` with the relation UDF `udf`.
    fn apply_in_python(
        &self,
        py: Python<'_>,
        udf: &crate::udf::PyAnonymousUdf,
    ) -> PyResult<PyDataFrame> {
        self.applied(py, self.inner.apply_in_python(udf.def(), udf.version()))
    }

    /// `transformWithState` / `transformWithStateInPandas` with the stateful processor `udf`.
    #[pyo3(signature = (udf, output_mode, time_mode, initial_state = None))]
    fn transform_with_state_in_python(
        &self,
        py: Python<'_>,
        udf: &crate::udf::PyAnonymousUdf,
        output_mode: &str,
        time_mode: &str,
        initial_state: Option<&Self>,
    ) -> PyResult<PyDataFrame> {
        let applied = self.inner.transform_with_state_in_python(
            udf.def(),
            udf.version(),
            output_mode,
            time_mode,
            initial_state.map(|i| &i.inner),
        );
        let mut out = self.applied(py, applied)?;
        // The initial rows are read when the query runs, maybe after the caller dropped their DataFrame.
        out.owned
            .extend(initial_state.iter().flat_map(|i| i.owned.iter().cloned()));
        Ok(out)
    }

    /// `applyInPandasWithState` with the function `udf` and a state row of the DDL type `state`.
    fn apply_in_pandas_with_state(
        &self,
        py: Python<'_>,
        udf: &crate::udf::PyAnonymousUdf,
        state: &str,
        output_mode: &str,
        timeout: &str,
    ) -> PyResult<PyDataFrame> {
        let applied = krishiv_types::parse_data_type(state).and_then(|state| {
            self.inner.apply_in_pandas_with_state(
                udf.def(),
                udf.version(),
                &state,
                output_mode,
                timeout,
            )
        });
        self.applied(py, applied)
    }
}
