// SPDX-License-Identifier: Apache-2.0
//! `krishiv._native.Session`: a handle on a `krishiv-session` `Session`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use krishiv_common::error::KrishivError;
use krishiv_exec::SourceFilter;
use krishiv_plan::ARROW_TABLE_PREFIX;
use krishiv_session::{
    PartitionBatches, PartitionedSource, PlannedPartitions, PlannedRead, Session, SessionBuilder,
    SourcePlanner, SourceRead,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::column::PyColumn;
use crate::dataframe::{OwnedTable, PyDataFrame};
use crate::errors::{block_on, block_on_sql, to_py};
use crate::stream::ArrowStream;

/// Numbers the tables `create_dataframe` registers.
static ARROW_TABLES: AtomicU64 = AtomicU64::new(0);

/// Whether `name` is a table `create_dataframe` registered (names match
/// case-insensitively, as the catalog's do).
fn is_arrow_table(name: &str) -> bool {
    name.get(..ARROW_TABLE_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(ARROW_TABLE_PREFIX))
}

/// `(name, catalog, description, location_uri)`.
type DatabaseRow = (String, String, Option<String>, String);
/// `(name, catalog, namespace, description, table_type, is_temporary)`.
type TableRow = (
    String,
    Option<String>,
    Option<Vec<String>>,
    Option<String>,
    String,
    bool,
);
/// `(name, description, data_type, nullable, is_partition, is_bucket, is_cluster)`.
type ColumnRow = (String, Option<String>, String, bool, bool, bool, bool);
/// `(name, catalog, namespace, description, class_name, is_temporary)`.
type FunctionRow = (
    String,
    Option<String>,
    Option<Vec<String>>,
    Option<String>,
    String,
    bool,
);

fn database_row(d: krishiv_session::spark_catalog::Database) -> DatabaseRow {
    (d.name, d.catalog, d.description, d.location_uri)
}

fn table_row(t: krishiv_session::spark_catalog::Table) -> TableRow {
    (
        t.name,
        t.catalog,
        t.namespace,
        t.description,
        t.table_type,
        t.is_temporary,
    )
}

fn function_row(f: krishiv_session::spark_catalog::Function) -> FunctionRow {
    (
        f.name,
        f.catalog,
        f.namespace,
        f.description,
        f.class_name,
        f.is_temporary,
    )
}

fn ids(ids: &[krishiv_session::QueryId]) -> Vec<String> {
    ids.iter().map(ToString::to_string).collect()
}

/// A Krishiv session.
#[pyclass(name = "Session", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub struct PySession {
    inner: Session,
    /// The session's state as `errors::LIVE_SESSIONS` holds it weakly, for a Ctrl-C to cancel through.
    live: std::sync::Arc<Session>,
    /// The session's Python UDF runtime, made by the first registration.
    udfs: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<crate::udf::runtime::PyUdfRuntime>>>,
}

impl PySession {
    /// The engine session behind this handle.
    pub(crate) fn session(&self) -> &Session {
        &self.inner
    }
}

/// The session of a builder's options. Catalog declarations (`krishiv.catalog.<name>.*`,
/// `spark.sql.catalog.<name>[.*]`, `krishiv.catalog.default`) are not configuration: they go to
/// an embedded catalog registry of the session's runtime (design P3-T067 §2), as `krishiv
/// server` passes its own, with the `iceberg-rest` factory when the module is built with it;
/// `spark.sql.defaultCatalog` names the default there and stays configuration under its one
/// spelling, as `krishiv server` keeps it. `spark.sql.catalog.spark_catalog[.*]` configures the
/// session catalog (delta-spark's `DeltaCatalog`, Iceberg's `SparkSessionCatalog`), not a declared
/// one, so it stays configuration, listed with the unknown-key warning as before. Without a
/// declaration the session is built as before, on a private runtime; with one it runs on a runtime
/// of its own, so it has a result cache of its own rather than the process-wide one (ADR 0037 §6).
/// Either way `readStream.format("kafka")` works when the module is built with `kafka`.
pub(crate) fn build_session(
    builder: SessionBuilder,
    config: Vec<(String, String)>,
) -> Result<Session, KrishivError> {
    use krishiv_session::catalog_decl::DeclMode;
    use krishiv_session::catalog_registry::CatalogSetup;

    if !config.iter().any(|(k, _)| declares(k)) {
        #[cfg(feature = "kafka")]
        let builder = builder
            .stream_source(std::sync::Arc::new(
                krishiv_connectors_kafka::KafkaSourceFactory,
            ))
            .stream_sink(std::sync::Arc::new(
                krishiv_connectors_kafka::KafkaSinkFactory,
            ));
        return config
            .into_iter()
            .fold(builder, |b, (k, v)| b.config(k, v))
            .build();
    }
    let mut setup = CatalogSetup::new(DeclMode::Embedded);
    #[cfg(feature = "catalog-iceberg-rest")]
    {
        setup = setup.factory(std::sync::Arc::new(
            krishiv_catalogs::declared::IcebergRestFactory,
        ));
    }
    #[cfg(feature = "catalog-sql")]
    {
        setup = setup.factory(std::sync::Arc::new(
            krishiv_catalogs::declared::IcebergSqlFactory,
        ));
    }
    #[cfg(feature = "catalog-unity")]
    {
        setup = setup.factory(std::sync::Arc::new(
            krishiv_catalogs::declared::UnityFactory,
        ));
    }
    let mut runtime = krishiv_session::EngineRuntime::builder();
    #[cfg(feature = "kafka")]
    {
        runtime = runtime
            .stream_source(std::sync::Arc::new(
                krishiv_connectors_kafka::KafkaSourceFactory,
            ))
            .stream_sink(std::sync::Arc::new(
                krishiv_connectors_kafka::KafkaSinkFactory,
            ));
    }
    for (key, value) in config {
        if declares(&key) {
            setup = setup.setting(key, value);
            continue;
        }
        if key.eq_ignore_ascii_case(SPARK_DEFAULT_CATALOG) {
            setup = setup.setting(key, value.clone());
            runtime = runtime.config(SPARK_DEFAULT_CATALOG, value);
            continue;
        }
        runtime = runtime.config(key, value);
    }
    builder.runtime(runtime.catalogs(setup).build()?).build()
}

/// Spark's default-catalog key, the one spelling configuration keeps.
const SPARK_DEFAULT_CATALOG: &str = "spark.sql.defaultCatalog";

/// Whether `key` declares a catalog to the registry: a declaration key that does not configure
/// the session catalog `spark_catalog`.
fn declares(key: &str) -> bool {
    const SESSION_CATALOG: &str = "spark.sql.catalog.spark_catalog";
    let lower = key.to_ascii_lowercase();
    let session_catalog = lower == SESSION_CATALOG
        || lower
            .strip_prefix(SESSION_CATALOG)
            .is_some_and(|rest| rest.starts_with('.'));
    !session_catalog && krishiv_session::catalog_decl::is_declaration_key(key)
}

#[pymethods]
impl PySession {
    /// A session with the configuration `config` (`(key, value)` pairs).
    #[new]
    #[pyo3(signature = (config=None))]
    fn new(py: Python<'_>, config: Option<Vec<(String, String)>>) -> PyResult<Self> {
        let inner = build_session(
            Session::builder().source("krishiv-python"),
            config.unwrap_or_default(),
        )
        .map_err(|e| to_py(py, &e))?;
        let live = std::sync::Arc::new(inner.clone());
        crate::errors::register_session(&live);
        let session = Self {
            inner,
            live,
            udfs: std::sync::Arc::default(),
        };
        // Every session runs unregistered UDFs (a DataFrame-side `udf(...)`
        // registers in no session), so it holds its runtime from the start;
        // the pool itself starts with the first call. After the exit hook
        // there is none (registration then raises, as before).
        let _ = session.udf_runtime(py);
        Ok(session)
    }

    /// A new session on this session's engine (`SparkSession.newSession`): its own configuration
    /// (the options this session was built with), temporary views and UDFs; the engine's
    /// catalog, warehouse and the principal's global temporary views are shared, as in Spark.
    fn new_session(&self, py: Python<'_>) -> Self {
        let inner = self.inner.new_session();
        inner.set_client_info(
            krishiv_session::Transport::Embedded,
            Some("krishiv-python"),
            None,
            None,
        );
        let live = std::sync::Arc::new(inner.clone());
        crate::errors::register_session(&live);
        let session = Self {
            inner,
            live,
            udfs: std::sync::Arc::default(),
        };
        // As `new`: every session holds its UDF runtime from the start.
        let _ = session.udf_runtime(py);
        session
    }

    /// A handle of this session whose frames carry the request tags `tags`
    /// (`SparkSession.addTag`): it shares the session's state and UDF runtime.
    fn tagged(&self, py: Python<'_>, tags: Vec<String>) -> PyResult<Self> {
        let inner = self
            .inner
            .with_request_tags(tags)
            .map_err(|e| to_py(py, &e))?;
        Ok(Self {
            inner,
            live: std::sync::Arc::clone(&self.live),
            udfs: std::sync::Arc::clone(&self.udfs),
        })
    }

    /// Cancels every running query of the session; their operation ids.
    fn interrupt_all(&self) -> Vec<String> {
        ids(&self.inner.interrupt_all())
    }

    /// Cancels the running queries that carry the request tag `tag`; their operation ids.
    fn interrupt_tag(&self, tag: &str) -> Vec<String> {
        ids(&self.inner.interrupt_tag(tag))
    }

    /// Cancels the query with operation id `id`; its id in a list, or an empty list.
    fn interrupt_operation(&self, id: &str) -> Vec<String> {
        // As Spark Connect: an id that is no operation's (malformed included) cancels nothing.
        match krishiv_session::QueryId::parse(id) {
            Ok(query) if self.inner.cancel(&query) => vec![query.to_string()],
            _ => Vec::new(),
        }
    }

    /// `text` as a SQL expression under this session's parser options, its `${name}`s
    /// substituted from this session's settings (`F.expr` of the active session).
    fn expr(&self, py: Python<'_>, text: &str) -> PyResult<PyColumn> {
        let column = self.inner.expr(text).map_err(|e| to_py(py, &e))?;
        Ok(PyColumn::wrap(column))
    }

    /// Runs the SQL query `query` through analysis; its DataFrame.
    ///
    /// With `substituted`, `query` is text `bind_sql` already substituted `${name}` in, so it is
    /// not substituted again (substitution is not idempotent).
    #[pyo3(signature = (query, substituted = false))]
    fn sql(&self, py: Python<'_>, query: &str, substituted: bool) -> PyResult<PyDataFrame> {
        let (session, owned) = (self.inner.clone(), query.to_owned());
        let inner = block_on_sql(py, query, async move {
            if substituted {
                session.sql_substituted_boxed(&owned).await
            } else {
                session.sql_boxed(&owned).await
            }
        })?;
        Ok(PyDataFrame::new(inner))
    }

    /// `sql` with its `?` markers bound to the single row of `data`, one column per marker in
    /// order, as a Flight SQL server binds a prepared statement's parameter row (the
    /// `krishiv.dbapi` embedded backend). `${name}` is already substituted in the result, so it
    /// runs as `sql(.., substituted=True)`. A column count other than the marker count is a
    /// `ValueError`.
    fn bind_parameters(
        &self,
        py: Python<'_>,
        sql: &str,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<String> {
        let (_, batches) = ArrowStream::from_arrow(data)?.read_all()?;
        // `${name}` is substituted in the statement's text before binding, never in a bound value.
        let sql = self
            .inner
            .substitute_variables(sql)
            .map_err(|e| to_py(py, &e))?;
        let markers = krishiv_sql::parameter_markers(
            &sql,
            self.inner.parser_options().double_quoted_identifiers,
        )
        .len();
        let batch = match batches.as_slice() {
            [batch] if batch.num_rows() == 1 && batch.num_columns() == markers => batch,
            _ => {
                return Err(PyValueError::new_err(format!(
                    "the statement has {markers} parameter markers: pass one row with {markers} columns"
                )));
            }
        };
        self.inner
            .bind_parameters(&sql, batch, 0)
            .map_err(|e| to_py(py, &e))
    }

    /// `query`, whose text reads each of `frames` by its name (`spark.sql(.., t=df)`; the
    /// caller holds them as temporary views while this runs); its DataFrame.
    #[pyo3(signature = (query, frames, substituted = false))]
    fn sql_over(
        &self,
        py: Python<'_>,
        query: &str,
        frames: Vec<(String, Bound<'_, PyDataFrame>)>,
        substituted: bool,
    ) -> PyResult<PyDataFrame> {
        // The result reads the session tables the frames own, so it holds them too.
        let owned_tables: Vec<_> = frames
            .iter()
            .flat_map(|(_, f)| f.get().owned.iter().cloned())
            .collect();
        let frames = frames.into_iter();
        let frames: Vec<_> = frames.map(|(n, f)| (n, f.get().inner.clone())).collect();
        let (session, owned) = (self.inner.clone(), query.to_owned());
        let inner = block_on_sql(py, query, async move {
            if substituted {
                session.sql_over_substituted(&owned, &frames).await
            } else {
                session.sql_over(&owned, &frames).await
            }
        })?;
        let mut frame = PyDataFrame::new(inner);
        frame.owned = owned_tables;
        Ok(frame)
    }

    /// `query` with its parameter markers bound to the `positional` or `named` values
    /// (`spark.sql(.., args=..)`): the text to run.
    fn bind_sql(
        &self,
        py: Python<'_>,
        query: &str,
        positional: Vec<PyColumn>,
        named: Vec<(String, PyColumn)>,
    ) -> PyResult<String> {
        let positional = positional.into_iter().map(|c| c.inner).collect();
        let named = named.into_iter().map(|(k, v)| (k, v.inner)).collect();
        self.inner
            .bind_sql_columns(query, positional, named)
            .map_err(|e| to_py(py, &e))
    }

    /// Registers a Python UDF (P2-T059): `wrapper` takes one
    /// `pyarrow.Array` per argument and returns one `pyarrow.Array` of
    /// `return_type` (a Spark DDL type) with as many values. The
    /// registration version, which plans name the UDF by.
    #[pyo3(signature = (name, eval_type, return_type, deterministic, thread_safe, wrapper))]
    #[expect(
        clippy::too_many_arguments,
        reason = "the fields of one registration, as Spark's UDF has them"
    )]
    fn register_python_udf(
        &self,
        py: Python<'_>,
        name: &str,
        eval_type: i32,
        return_type: &str,
        deterministic: bool,
        thread_safe: bool,
        wrapper: Py<PyAny>,
    ) -> PyResult<u32> {
        let eval_type = krishiv_plan::PythonEvalType::from_code(eval_type).ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err(format!(
                "unsupported Python UDF eval type {eval_type}"
            ))
        })?;
        // A registered UDF's type string reads a bare `TIMESTAMP` as the session's timestamp type.
        let opts = self.inner.parser_options();
        let return_type = krishiv_types::parse_data_type_with(
            return_type,
            krishiv_types::TypeGrammar::new(opts.spark_4_3),
            opts.timestamp_ntz,
        )
        .map_err(|e| to_py(py, &e))?;
        let runtime = self.udf_runtime(py)?;
        let entry = self
            .inner
            .register_python_udf(krishiv_session::PythonUdfDef {
                name: name.to_owned(),
                eval_type,
                return_type,
                deterministic,
                thread_safe,
            });
        runtime.insert(entry.def.name.clone(), entry.version, wrapper, thread_safe);
        Ok(entry.version)
    }

    /// `options` are `spark.read`'s for this table, in the order they were set; `secrets` as
    /// [`Self::read`]'s.
    #[pyo3(signature = (name, options = Vec::new(), secrets = Vec::new()))]
    #[expect(clippy::needless_pass_by_value, reason = "PyO3 extracts an owned Vec")]
    fn table(
        &self,
        name: &str,
        options: Vec<(String, String)>,
        secrets: Vec<(String, String, String)>,
    ) -> PyDataFrame {
        let reader = options
            .iter()
            .fold(self.inner.read(), |r, (k, v)| r.option(k, v));
        let reader = secrets
            .iter()
            .fold(reader, |r, (o, scope, key)| r.option_secret(o, scope, key));
        PyDataFrame::new(reader.table(name))
    }

    /// The changes of the table `name` (`spark.read.changes`), with `options` as for [`Self::table`].
    #[pyo3(signature = (name, options = Vec::new()))]
    #[expect(clippy::needless_pass_by_value, reason = "PyO3 extracts an owned Vec")]
    fn changes(
        &self,
        py: Python<'_>,
        name: &str,
        options: Vec<(String, String)>,
    ) -> PyResult<PyDataFrame> {
        let reader = options
            .iter()
            .fold(self.inner.read(), |r, (k, v)| r.option(k, v));
        reader
            .changes(name)
            .map(PyDataFrame::new)
            .map_err(|e| to_py(py, &e))
    }

    /// The rows of the table-valued function `name` called with `args` (`spark.tvf`).
    fn table_function(&self, name: &str, args: Vec<PyColumn>) -> PyDataFrame {
        let args = args.into_iter().map(|c| c.inner);
        PyDataFrame::new(self.inner.table_function(name, args))
    }

    /// Drops the temporary table or view `name`; whether it existed. The
    /// tables that hold `create_dataframe` data are not the user's to drop:
    /// a DataFrame still reads them.
    fn drop_temp_view(&self, name: &str) -> bool {
        !is_arrow_table(name) && self.inner.drop_temp_view(name)
    }

    /// The DataFrame reading the files `paths` as `format`, with `options`
    /// and the user's schema, if any: `schema_json` a struct type's JSON form
    /// (`StructType.json()`), or `schema_ddl` a DDL string (`"a INT"`), as
    /// PySpark's `DataFrameReader.schema` hands either to Spark. `secrets` are the options that
    /// name a secret, as (option, scope, key); no name is also in `options`.
    #[pyo3(signature = (format, paths, options=None, schema_json=None, schema_ddl=None, secrets=Vec::new()))]
    #[expect(clippy::too_many_arguments, reason = "one Python call's arguments")]
    fn read(
        &self,
        py: Python<'_>,
        format: &str,
        paths: Vec<String>,
        options: Option<Vec<(String, String)>>,
        schema_json: Option<&str>,
        schema_ddl: Option<&str>,
        secrets: Vec<(String, String, String)>,
    ) -> PyResult<PyDataFrame> {
        let mut reader = self.inner.read().format(format);
        for (option, scope, key) in secrets {
            reader = reader.option_secret(&option, &scope, &key);
        }
        for (key, value) in options.unwrap_or_default() {
            reader = reader.option(&key, &value);
        }
        if let Some(json) = schema_json {
            match krishiv_types::DataType::from_json(json) {
                Ok(krishiv_types::DataType::Struct(s)) => reader = reader.schema(s),
                Ok(other) => {
                    let e = krishiv_common::error::InvalidSchemaNonStructType {
                        input_schema: format!("\"{json}\""),
                        data_type: format!("\"{}\"", other.sql()),
                    };
                    return Err(to_py(py, &e.into()));
                }
                Err(e) => return Err(to_py(py, &e)),
            }
        }
        if let Some(ddl) = schema_ddl {
            reader = reader.schema_ddl(ddl).map_err(|e| to_py(py, &e))?;
        }
        Ok(PyDataFrame::new(reader.load(paths)))
    }

    /// A DataFrame of the Arrow data `data` (any object implementing the
    /// Arrow PyCapsule interface), read now. The data lives in a temporary
    /// table of a generated name that the returned DataFrame (and those
    /// derived from it) own: it is dropped with the last of them.
    fn create_dataframe(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<PyDataFrame> {
        let (schema, batches) = ArrowStream::from_arrow(data)?.read_all()?;
        let name = format!(
            "{ARROW_TABLE_PREFIX}{}",
            ARROW_TABLES.fetch_add(1, Ordering::Relaxed)
        );
        self.inner
            .register_batches(&name, schema, batches)
            .map_err(|e| to_py(py, &e))?;
        Ok(PyDataFrame {
            inner: self.inner.table(&name),
            owned: vec![OwnedTable::new(self.inner.clone(), name)],
        })
    }

    /// A DataFrame over a Python data source (design P3-T040): `schema` is any Arrow
    /// object carrying the source's schema (read now, from an empty table), `read` a
    /// callable returning the planned partitions: an object with `count` and
    /// `open(index)`, an iterator of Arrow record batches of that schema. The engine
    /// calls `read` once for every scan of the table in a query, so a source that lists
    /// its partitions there sees new ones on the next action, and reads the partitions in
    /// parallel, batch by batch. A failure of `read` is `PYTHON_EXCEPTION`; a planning
    /// failure the Python side classed as `PYTHON_DATA_SOURCE_ERROR` keeps its action and type.
    ///
    /// `plan`, when given, is called once per physical plan whose scan has filters the source can be
    /// offered, with `[(kind, attribute path, value)]`; it returns `(pushed flags, read)` where `read`
    /// is as above for that plan, or `None` for the table's own `read` (design P3-T040 part 2 §4).
    #[pyo3(signature = (label, schema, read, plan=None))]
    fn register_python_source(
        &self,
        py: Python<'_>,
        label: &str,
        schema: &Bound<'_, PyAny>,
        read: Py<PyAny>,
        plan: Option<Py<PyAny>>,
    ) -> PyResult<PyDataFrame> {
        let (schema, _) = ArrowStream::from_arrow(schema)?.read_all()?;
        // The load's number alone tells it from every other load of the process, so the class and the
        // options add nothing here.
        let load =
            krishiv_session::SourceLoad::Counter(ARROW_TABLES.fetch_add(1, Ordering::Relaxed));
        let name = krishiv_session::PythonSourceIdentity {
            registration: label,
            class_digest: &[],
            options: &[],
            user_schema: None,
        }
        .table_name(load);
        let source = python_partitioned_source(read);
        let planner = plan.map(|plan| {
            std::sync::Arc::new(PythonPlanner {
                plan: std::sync::Arc::new(plan),
                unfiltered: source.clone(),
            }) as std::sync::Arc<dyn SourcePlanner>
        });
        let guard = self
            .inner
            .put_source_provider(&name, label, schema, source, planner)
            .map_err(|e| to_py(py, &e))?;
        Ok(PyDataFrame {
            inner: self.inner.table(&name),
            owned: vec![OwnedTable::source(guard)],
        })
    }

    /// Names of the session's temporary tables and views (with the tables
    /// that hold `create_dataframe` data).
    fn temp_table_names(&self) -> Vec<String> {
        self.inner.temp_table_names()
    }

    /// Whether `name` is a table that holds `create_dataframe` data.
    #[staticmethod]
    fn is_dataframe_table(name: &str) -> bool {
        is_arrow_table(name)
    }

    /// Drops every cached relation (Spark's `CLEAR CACHE` and
    /// `spark.catalog.clearCache`).
    fn clear_cache(&self) {
        self.inner.clear_cache();
    }

    /// Drops the cached relations reading the table `name` (Spark's
    /// `UNCACHE TABLE`).
    fn uncache_table(&self, name: &str) {
        self.inner.uncache_table(name);
    }

    /// Drops the cached relations reading the table `name` (Spark's
    /// `REFRESH TABLE`).
    fn refresh_table(&self, name: &str) {
        self.inner.refresh_table(name);
    }

    /// Drops the cached relations reading files by path (Spark's
    /// `REFRESH path`).
    fn refresh_files(&self) {
        self.inner.refresh_files();
    }

    // ---- spark.catalog (`krishiv_session::Catalog`); the Python `Catalog` wraps the tuples in named tuples ----

    /// The current catalog's name.
    fn catalog_current_catalog(&self) -> String {
        self.inner.catalog().current_catalog()
    }

    /// Makes `name` the current catalog (`CATALOG_NOT_FOUND` for any but `spark_catalog`).
    fn catalog_set_current_catalog(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(py, async move {
            session.catalog().set_current_catalog(&name).await
        })
    }

    /// The catalogs' names.
    fn catalog_list_catalogs(&self) -> Vec<String> {
        self.inner.catalog().list_catalogs()
    }

    /// The current database's name.
    fn catalog_current_database(&self) -> String {
        self.inner.catalog().current_database()
    }

    /// Makes `name` the current database.
    fn catalog_set_current_database(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(py, async move {
            session.catalog().set_current_database(&name).await
        })
    }

    /// `(name, catalog, description, location_uri)` of the databases matching `pattern`.
    #[pyo3(signature = (pattern=None))]
    fn catalog_list_databases(
        &self,
        py: Python<'_>,
        pattern: Option<String>,
    ) -> PyResult<Vec<DatabaseRow>> {
        let session = self.inner.clone();
        let rows = block_on(py, async move {
            session.catalog().list_databases(pattern.as_deref()).await
        })?;
        Ok(rows.into_iter().map(database_row).collect())
    }

    /// The database `name`, as [`Self::catalog_list_databases`] rows.
    fn catalog_get_database(&self, py: Python<'_>, name: &str) -> PyResult<DatabaseRow> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(
            py,
            async move { session.catalog().get_database(&name).await },
        )
        .map(database_row)
    }

    /// Whether the database `name` exists.
    fn catalog_database_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(
            py,
            async move { session.catalog().database_exists(&name).await },
        )
    }

    /// `(name, catalog, namespace, description, table_type, is_temporary)` of the tables in `database`.
    #[pyo3(signature = (database=None, pattern=None))]
    fn catalog_list_tables(
        &self,
        py: Python<'_>,
        database: Option<String>,
        pattern: Option<String>,
    ) -> PyResult<Vec<TableRow>> {
        let session = self.inner.clone();
        let rows = block_on(py, async move {
            session
                .catalog()
                .list_tables(database.as_deref(), pattern.as_deref())
                .await
        })?;
        Ok(rows.into_iter().map(table_row).collect())
    }

    /// The table or view `name`, as [`Self::catalog_list_tables`] rows.
    fn catalog_get_table(&self, py: Python<'_>, name: &str) -> PyResult<TableRow> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(py, async move { session.catalog().get_table(&name).await }).map(table_row)
    }

    /// Whether the table or view `name` exists.
    fn catalog_table_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(
            py,
            async move { session.catalog().table_exists(&name).await },
        )
    }

    /// `(name, description, data_type, nullable, is_partition, is_bucket, is_cluster)` of the columns of `name`.
    fn catalog_list_columns(&self, py: Python<'_>, name: &str) -> PyResult<Vec<ColumnRow>> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        let rows = block_on(
            py,
            async move { session.catalog().list_columns(&name).await },
        )?;
        Ok(rows
            .into_iter()
            .map(|c| {
                (
                    c.name,
                    c.description,
                    c.data_type,
                    c.nullable,
                    c.is_partition,
                    c.is_bucket,
                    c.is_cluster,
                )
            })
            .collect())
    }

    /// `(name, catalog, namespace, description, class_name, is_temporary)` of the functions matching
    /// `pattern`, with the stored ones of `database` (the current one when `None`).
    #[pyo3(signature = (pattern=None, database=None))]
    fn catalog_list_functions(
        &self,
        py: Python<'_>,
        pattern: Option<String>,
        database: Option<String>,
    ) -> PyResult<Vec<FunctionRow>> {
        let session = self.inner.clone();
        let rows = block_on(py, async move {
            session
                .catalog()
                .list_functions_in(database.as_deref(), pattern.as_deref())
                .await
        })?;
        Ok(rows.into_iter().map(function_row).collect())
    }

    /// The function `name`, as [`Self::catalog_list_functions`] rows.
    fn catalog_get_function(&self, py: Python<'_>, name: &str) -> PyResult<FunctionRow> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(
            py,
            async move { session.catalog().get_function(&name).await },
        )
        .map(function_row)
    }

    /// Whether the function `name` exists.
    fn catalog_function_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let (session, name) = (self.inner.clone(), name.to_owned());
        block_on(
            py,
            async move { session.catalog().function_exists(&name).await },
        )
    }

    /// Bytes the relation cache holds now.
    fn cache_reserved(&self) -> usize {
        self.inner.cache_reserved()
    }

    fn conf_is_modifiable(&self, key: &str) -> bool {
        self.inner.conf().is_modifiable(key)
    }

    /// Whether `key` is a registered configuration entry (by its key or a Spark alias): Spark's
    /// `isModifiable` is false for any other key.
    #[staticmethod]
    fn conf_is_registered(key: &str) -> bool {
        krishiv_common::config::lookup(krishiv_common::config::resolve_alternative(key)).is_some()
    }

    fn conf_get(&self, key: &str) -> Option<String> {
        self.inner.conf().get(key)
    }

    /// What Spark's `spark.conf.get(key)` answers (acceptance SV-3): `(found, value)`; a key Spark registers
    /// and Krishiv does not answers Spark's default, `(true, None)` for an optional one, and `(false, None)`
    /// is `SQL_CONF_NOT_FOUND`.
    fn conf_get_as_spark(&self, py: Python<'_>, key: &str) -> PyResult<(bool, Option<String>)> {
        match self.inner.conf().get_as_spark(key) {
            krishiv_session::SparkConfValue::Value(v) => Ok((true, Some(v))),
            krishiv_session::SparkConfValue::NoValue => Ok((true, None)),
            krishiv_session::SparkConfValue::NotFound => Ok((false, None)),
            invalid => match invalid.into_error() {
                Some(e) => Err(to_py(py, &e)),
                None => Ok((false, None)),
            },
        }
    }

    /// Whether `key` is a non-static entry Spark registers and Krishiv does not (acceptance SV-3): Spark's
    /// `isModifiable` is true for it.
    fn conf_is_spark_session_key(&self, key: &str) -> bool {
        self.inner
            .conf()
            .spark_entry(key)
            .is_some_and(|e| !e.is_static)
    }

    fn conf_set(&self, py: Python<'_>, key: &str, value: &str) -> PyResult<()> {
        self.inner.conf().set(key, value).map_err(|e| to_py(py, &e))
    }

    fn conf_unset(&self, py: Python<'_>, key: &str) -> PyResult<()> {
        self.inner.conf().unset(key).map_err(|e| to_py(py, &e))
    }

    /// The engine's metrics snapshot as plain dicts: each has `name`,
    /// `kind` (`counter`, `gauge` or `histogram`), `unit` and `labels`;
    /// counters and gauges add `value` (gauges also `worker_id`);
    /// histograms add cumulative `buckets` as `(le, count)` pairs with
    /// `count` and `sum`. Query series appear only for queries that ran
    /// while `krishiv.metrics.enabled` was true.
    fn metrics(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        self.inner
            .metrics()
            .dicts()
            .into_iter()
            .map(|d| metric_dict(py, &d))
            .collect()
    }
}

/// One [`MetricDict`](krishiv_session::MetricDict) as a Python dict.
fn metric_dict(py: Python<'_>, d: &krishiv_session::MetricDict) -> PyResult<Py<PyAny>> {
    let out = pyo3::types::PyDict::new(py);
    out.set_item("name", d.name)?;
    out.set_item("kind", d.kind)?;
    out.set_item("unit", d.unit)?;
    let labels = pyo3::types::PyDict::new(py);
    for (name, value) in &d.labels {
        labels.set_item(name, value)?;
    }
    out.set_item("labels", labels)?;
    if let Some(value) = d.value {
        out.set_item("value", value)?;
    }
    if let Some(worker_id) = &d.worker_id {
        out.set_item("worker_id", worker_id)?;
    }
    if let Some(buckets) = &d.buckets {
        let pairs: Vec<(f64, u64)> = buckets.clone();
        out.set_item("buckets", pairs)?;
    }
    if let Some(count) = d.count {
        out.set_item("count", count)?;
    }
    if let Some(sum) = d.sum {
        out.set_item("sum", sum)?;
    }
    Ok(out.into_any().unbind())
}

impl PySession {
    /// The session's Python UDF runtime, made (and given to the session) on
    /// first use, its calls on the process's pool.
    fn udf_runtime(
        &self,
        py: Python<'_>,
    ) -> PyResult<std::sync::Arc<crate::udf::runtime::PyUdfRuntime>> {
        if let Some(r) = self.udfs.get() {
            return Ok(std::sync::Arc::clone(r));
        }
        let threads = self
            .inner
            .conf()
            .get("krishiv.python.udf.threads")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let executor_threads =
            krishiv_exec::Executor::parallelism(self.inner.runtime().executor().as_ref());
        let size = crate::udf::pool_size(py, threads, executor_threads)?;
        let made = std::sync::Arc::new(crate::udf::runtime::PyUdfRuntime::new(
            size,
            self.inner.conf(),
        ));
        let runtime = std::sync::Arc::clone(self.udfs.get_or_init(|| made));
        self.inner
            .set_python_udf_runtime(std::sync::Arc::clone(&runtime)
                as std::sync::Arc<dyn krishiv_exec::python_eval::UdfRuntime>);
        Ok(runtime)
    }
}

/// A failure of the Python side of a data source as the engine's error: a planning failure the
/// reader's Python side already classed as `PYTHON_DATA_SOURCE_ERROR` keeps its action and type
/// (Spark's `pythonDataSourceError` pairs); every other exception of user code is Spark's
/// `PYTHON_EXCEPTION`, as a task of the read raises it.
fn source_failure(py: Python<'_>, err: &PyErr) -> krishiv_common::error::KrishivError {
    let value = err.value(py);
    let class = value
        .call_method0("getCondition")
        .and_then(|c| c.extract::<String>())
        .ok();
    if matches!(class.as_deref(), Some("PYTHON_DATA_SOURCE_ERROR")) {
        let parameter = |key: &str| {
            value
                .call_method0("getMessageParameters")
                .and_then(|p| p.get_item(key))
                .and_then(|v| v.extract::<String>())
                .unwrap_or_default()
        };
        return krishiv_common::error::KrishivError::from(
            krishiv_common::error::PythonDataSourceError {
                action: parameter("action"),
                r#type: parameter("type"),
                msg: parameter("msg"),
            },
        );
    }
    let traceback = err
        .traceback(py)
        .and_then(|t| t.format().ok())
        .unwrap_or_default();
    krishiv_common::error::KrishivError::from(krishiv_common::error::PythonException {
        msg: "An exception was thrown from the Python worker".to_owned(),
        traceback: format!("{traceback}{err}"),
    })
}

/// A Python data source whose planned read is `read()`: an object with the number of partitions
/// in `count` and an iterator of Arrow record batches per partition from `open(index)`.
fn python_partitioned_source(read: Py<PyAny>) -> SourceRead {
    SourceRead::Partitions(Arc::new(PythonPartitions { read }))
}

struct PythonPartitions {
    read: Py<PyAny>,
}

impl PartitionedSource for PythonPartitions {
    fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
        Python::attach(|py| {
            let planned = self.read.call0(py).map_err(|e| source_failure(py, &e))?;
            let count = planned
                .getattr(py, "count")
                .and_then(|count| count.extract::<usize>(py))
                .map_err(|e| source_failure(py, &e))?;
            Ok(Arc::new(PythonPlanned { count, planned }) as Arc<dyn PlannedPartitions>)
        })
    }
}

struct PythonPlanned {
    count: usize,
    planned: Py<PyAny>,
}

impl PlannedPartitions for PythonPlanned {
    fn count(&self) -> usize {
        self.count
    }

    fn open(&self, partition: usize) -> Result<PartitionBatches, KrishivError> {
        Python::attach(|py| {
            let batches = self
                .planned
                .call_method1(py, "open", (partition,))
                .map_err(|e| source_failure(py, &e))?;
            Ok(Box::new(PythonBatches { batches }) as PartitionBatches)
        })
    }
}

/// The batches of one partition; each `next` holds the GIL only while Python makes one batch.
struct PythonBatches {
    batches: Py<PyAny>,
}

impl Iterator for PythonBatches {
    type Item = Result<RecordBatch, KrishivError>;

    fn next(&mut self) -> Option<Self::Item> {
        Python::attach(|py| {
            let next = self.batches.bind(py).try_iter().and_then(|mut batches| {
                batches
                    .next()
                    .transpose()?
                    .map(|batch| record_batch(&batch))
                    .transpose()
            });
            next.map_err(|e| source_failure(py, &e)).transpose()
        })
    }
}

impl Drop for PythonBatches {
    /// Closes the generator now, so the reader's `finally` runs when a limit, a cancel or a failure ends the read
    /// early: a `Py` dropped without the GIL waits for the next thread that takes it.
    fn drop(&mut self) {
        // `None` while the interpreter shuts down.
        Python::try_attach(|py| {
            if let Err(e) = self.batches.call_method0(py, "close") {
                // As Python treats a failure in a generator it collects.
                e.write_unraisable(py, Some(self.batches.bind(py)));
            }
        });
    }
}

/// One `pyarrow.RecordBatch` as an Arrow batch, over the C data interface.
fn record_batch(batch: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let (schema, mut batches) = ArrowStream::from_arrow(batch)?.read_all()?;
    if batches.len() > 1 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "a data source partition yields one Arrow record batch at a time",
        ));
    }
    Ok(batches
        .pop()
        .unwrap_or_else(|| RecordBatch::new_empty(schema)))
}

/// A source's planning in Python: `reader()`, `pushFilters` and `partitions()`.
struct PythonPlanner {
    plan: std::sync::Arc<Py<PyAny>>,
    /// The table's read without filters, the answer while nothing is offered to the source.
    unfiltered: SourceRead,
}

impl SourcePlanner for PythonPlanner {
    fn plan(
        &self,
        filters: &[SourceFilter],
    ) -> Result<PlannedRead, krishiv_common::error::KrishivError> {
        // User Python, on a thread of its own: no engine thread waits holding the GIL, and the
        // statement's cancel ends the wait at once.
        let filters = filters.to_vec();
        // Cloned as an `Arc`: a `Py` clone needs the GIL on this thread, which a cancel could not interrupt.
        let plan = std::sync::Arc::clone(&self.plan);
        let unfiltered = self.unfiltered.clone();
        krishiv_session::run_python_source_call(move || {
            Python::attach(|py| {
                let offered = filters
                    .iter()
                    .map(|f| filter_spec(py, f))
                    .collect::<PyResult<Vec<_>>>()
                    .map_err(|e| source_failure(py, &e))?;
                let answer = plan
                    .call1(py, (offered,))
                    .map_err(|e| source_failure(py, &e))?;
                let (pushed, read): (Vec<bool>, Option<Py<PyAny>>) =
                    answer.extract(py).map_err(|e| source_failure(py, &e))?;
                Ok(PlannedRead {
                    pushed,
                    read: read.map_or(unfiltered, python_partitioned_source),
                })
            })
        })
    }
}

/// One filter as `(kind, attribute path, value)`; `Not` is `("Not", (), inner spec)`.
fn filter_spec<'py>(py: Python<'py>, filter: &SourceFilter) -> PyResult<Bound<'py, PyAny>> {
    use pyo3::types::PyTuple;
    let path = |p: &krishiv_io::ColumnPath| PyTuple::new(py, p.0.iter());
    let leaf = |kind: &str, p: &krishiv_io::ColumnPath, value: Bound<'py, PyAny>| {
        PyTuple::new(
            py,
            [
                kind.into_pyobject(py)?.into_any(),
                path(p)?.into_any(),
                value,
            ],
        )
        .map(Bound::into_any)
    };
    match filter {
        SourceFilter::EqualTo(p, v) => leaf("EqualTo", p, scalar(py, v)?),
        SourceFilter::EqualNullSafe(p, v) => leaf("EqualNullSafe", p, scalar(py, v)?),
        SourceFilter::GreaterThan(p, v) => leaf("GreaterThan", p, scalar(py, v)?),
        SourceFilter::GreaterThanOrEqual(p, v) => leaf("GreaterThanOrEqual", p, scalar(py, v)?),
        SourceFilter::LessThan(p, v) => leaf("LessThan", p, scalar(py, v)?),
        SourceFilter::LessThanOrEqual(p, v) => leaf("LessThanOrEqual", p, scalar(py, v)?),
        SourceFilter::In(p, vs) => {
            let values = vs
                .iter()
                .map(|v| scalar(py, v))
                .collect::<PyResult<Vec<_>>>()?;
            leaf("In", p, pyo3::types::PyList::new(py, values)?.into_any())
        }
        SourceFilter::IsNull(p) => leaf("IsNull", p, py.None().into_bound(py)),
        SourceFilter::IsNotNull(p) => leaf("IsNotNull", p, py.None().into_bound(py)),
        SourceFilter::StringStartsWith(p, s) => {
            leaf("StringStartsWith", p, s.into_pyobject(py)?.into_any())
        }
        SourceFilter::StringEndsWith(p, s) => {
            leaf("StringEndsWith", p, s.into_pyobject(py)?.into_any())
        }
        SourceFilter::StringContains(p, s) => {
            leaf("StringContains", p, s.into_pyobject(py)?.into_any())
        }
        SourceFilter::Not(inner) => PyTuple::new(
            py,
            [
                "Not".into_pyobject(py)?.into_any(),
                PyTuple::empty(py).into_any(),
                filter_spec(py, inner)?,
            ],
        )
        .map(Bound::into_any),
    }
}

/// A pushed literal as the Python value `pushFilters` sees (`Decimal`, `date`, `datetime` as Spark's).
fn scalar<'py>(py: Python<'py>, value: &krishiv_io::ScalarValue) -> PyResult<Bound<'py, PyAny>> {
    use krishiv_io::ScalarValue as V;
    let datetime = || py.import("datetime");
    Ok(match value {
        V::Null => py.None().into_bound(py),
        V::Boolean(v) => v.into_pyobject(py)?.to_owned().into_any(),
        V::Int8(v) => v.into_pyobject(py)?.into_any(),
        V::Int16(v) => v.into_pyobject(py)?.into_any(),
        V::Int32(v) => v.into_pyobject(py)?.into_any(),
        V::Int64(v) => v.into_pyobject(py)?.into_any(),
        V::Float32(v) => v.into_pyobject(py)?.into_any(),
        V::Float64(v) => v.into_pyobject(py)?.into_any(),
        V::Utf8(v) => v.into_pyobject(py)?.into_any(),
        V::Binary(v) => pyo3::types::PyBytes::new(py, v).into_any(),
        V::Decimal128 {
            unscaled, scale, ..
        } => {
            let text = if *scale > 0 {
                format!("{unscaled}E-{scale}")
            } else {
                format!("{unscaled}E{}", -i32::from(*scale))
            };
            py.import("decimal")?.getattr("Decimal")?.call1((text,))?
        }
        V::Date32(days) => datetime()?
            .getattr("date")?
            .call_method1("fromordinal", (i64::from(*days) + 719_163,))?,
        // TIMESTAMP: an aware UTC `datetime`, whatever the session zone (the oracle's `timestamp_ltz.json`).
        V::TimestampMicros(micros) => {
            // Spark 4.3.0 hands `zoneinfo.ZoneInfo(key='UTC')`, not `datetime.timezone.utc`.
            let utc = py
                .import("zoneinfo")?
                .getattr("ZoneInfo")?
                .call1(("UTC",))?;
            let epoch = datetime()?
                .getattr("datetime")?
                .call1((1970, 1, 1, 0, 0, 0, 0, utc))?;
            let delta = datetime()?.getattr("timedelta")?.call1((0, 0, *micros))?;
            epoch.call_method1("__add__", (delta,))?
        }
        // TIMESTAMP_NTZ: a naive `datetime`.
        V::TimestampNtzMicros(micros) => {
            let epoch = datetime()?.getattr("datetime")?.call1((1970, 1, 1))?;
            let delta = datetime()?.getattr("timedelta")?.call1((0, 0, *micros))?;
            epoch.call_method1("__add__", (delta,))?
        }
        _ => {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "a pushed value of a type with no Python form",
            ));
        }
    })
}
