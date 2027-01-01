// SPDX-License-Identifier: Apache-2.0
//! The native half of `krishiv.pipelines`: a pipeline graph being defined, its deployment and run, and
//! the calls on a session's stored pipelines.
//!
//! Python holds the decorators and the result classes; every rule (names, selections, storage,
//! rights, what a deployment refreshes) is the session crate's. A dataset defined by a Python function
//! is registered without a relation, so deploying it answers the engine's own refusal of client code.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::{
    InvalidSchemaNonStructType, KrishivError, TempViewNameTooManyNameParts,
};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_session::Session;
use krishiv_session::pipeline_graph::{
    CdcExpr, DefinitionLanguage, FlowQuery, GraphFlow, GraphName, GraphSink, GraphTable,
    GraphTableKind, GraphView, NameScope, PipelineGraphBuilder, PipelineSpec, PipelineStart,
    RunSelection, ScdType, SourceLocation, SpecError, parse_name, parse_schema, register_sql,
};
use krishiv_session::pipelines::{
    AutoCdcPlan, Decision, DeployPlan, PipelineKey, PipelineRun, PipelineStatus, RefreshKind,
    RunEvent, RunRecord,
};
use krishiv_types::{DataType, StructType};
use pyo3::exceptions::{PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

use crate::errors::{block_on, to_py};
use crate::session::PySession;
use crate::stream::{SIGNAL_POLL, Waiter};

/// Where a Python definition stands: its file and line.
type Location = (Option<String>, Option<u32>);

/// The plan of a deployment, and the id and status of the run that followed it.
type Started<'py> = (Bound<'py, PyDict>, Option<(String, &'static str)>);

/// A pipeline being defined: the graph, and the name and storage it runs with.
#[pyclass(name = "PipelineGraph", module = "krishiv._native", frozen)]
pub(crate) struct PyPipelineGraph {
    session: Session,
    spec: PipelineSpec,
    graph: Mutex<PipelineGraphBuilder>,
}

impl fmt::Debug for PyPipelineGraph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PyPipelineGraph")
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

impl PyPipelineGraph {
    fn with_graph<T>(&self, work: impl FnOnce(&mut PipelineGraphBuilder) -> T) -> T {
        work(&mut self.graph.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn new_of(session: &Session, spec: PipelineSpec) -> Self {
        let graph = spec
            .graph(NameScope {
                catalog: session.catalog().current_catalog(),
                database: session.catalog().current_database(),
            })
            .case_sensitive(session.parser_options().case_sensitive);
        Self {
            session: session.clone(),
            spec,
            graph: Mutex::new(graph),
        }
    }
}

#[pymethods]
impl PyPipelineGraph {
    /// A pipeline without a spec file.
    #[new]
    #[pyo3(signature = (session, storage, name, catalog, database, configuration))]
    fn new(
        session: &PySession,
        storage: String,
        name: String,
        catalog: Option<String>,
        database: Option<String>,
        configuration: BTreeMap<String, String>,
    ) -> Self {
        let spec = PipelineSpec {
            name,
            storage,
            catalog,
            database,
            configuration,
            libraries: Vec::new(),
            root: PathBuf::new(),
        };
        Self::new_of(session.session(), spec)
    }

    /// The pipeline of a spec file; `path` may also be the folder that holds one.
    #[staticmethod]
    fn load(py: Python<'_>, session: &PySession, path: PathBuf) -> PyResult<Self> {
        let spec = py
            .detach(|| {
                let file = if path.is_dir() {
                    PipelineSpec::find(&path)?
                } else {
                    path
                };
                PipelineSpec::load(&file)
            })
            .map_err(|e| spec_error(py, e))?;
        Ok(Self::new_of(session.session(), spec))
    }

    #[getter]
    fn name(&self) -> &str {
        &self.spec.name
    }

    #[getter]
    fn storage(&self) -> &str {
        &self.spec.storage
    }

    /// The folder of the spec file, which definition files are named from.
    #[getter]
    fn root(&self) -> PathBuf {
        self.spec.root.clone()
    }

    /// The definition files of the spec: path, name from the root, and whether it is SQL.
    fn files(&self, py: Python<'_>) -> PyResult<Vec<(PathBuf, String, bool)>> {
        let files = py
            .detach(|| self.spec.files())
            .map_err(|e| spec_error(py, e))?;
        Ok(files
            .into_iter()
            .map(|f| (f.path, f.name, f.language == DefinitionLanguage::Sql))
            .collect())
    }

    /// Registers the definitions of a SQL file; `name` is what errors call the file.
    fn register_sql(&self, py: Python<'_>, name: &str, text: &str) -> PyResult<()> {
        let parser = self.session.parser_options();
        self.with_graph(|graph| register_sql(graph, name, text, &parser))
            .map_err(|e| to_py(py, &e))
    }

    /// Registers a table; `schema` is a DDL string, or a struct type's JSON when `schema_is_json`.
    #[expect(
        clippy::too_many_arguments,
        reason = "one parameter per argument of the Python decorators"
    )]
    fn register_table(
        &self,
        py: Python<'_>,
        name: &str,
        streaming: bool,
        comment: Option<String>,
        schema: Option<(String, bool)>,
        format: Option<String>,
        partition_cols: Vec<String>,
        cluster_by: Vec<String>,
        properties: BTreeMap<String, String>,
        location: Location,
    ) -> PyResult<()> {
        let parser = self.session.parser_options();
        let register = || -> Result<(), KrishivError> {
            let parts = parse_name(name, &parser)?;
            let schema = match schema {
                None => None,
                Some((json, true)) => Some(struct_of(&json)?),
                Some((ddl, false)) => Some(parse_schema(&ddl, &parser)?),
            };
            self.with_graph(|graph| {
                let name = GraphName::qualified(parts, graph.scope())?;
                graph.add_table(GraphTable {
                    name,
                    kind: if streaming {
                        GraphTableKind::StreamingTable
                    } else {
                        GraphTableKind::MaterializedView
                    },
                    schema,
                    format,
                    partition_cols,
                    clustering_columns: cluster_by,
                    primary_key: Vec::new(),
                    properties,
                    comment: comment.filter(|c| !c.is_empty()),
                    location: source(location),
                });
                Ok(())
            })
        };
        register().map_err(|e| to_py(py, &e))
    }

    /// Registers a temporary view, which has a name of one part.
    fn register_temporary_view(
        &self,
        py: Python<'_>,
        name: &str,
        comment: Option<String>,
        location: Location,
    ) -> PyResult<()> {
        let parts = parse_name(name, &self.session.parser_options()).map_err(|e| to_py(py, &e))?;
        if parts.len() > 1 {
            let error = TempViewNameTooManyNameParts {
                actual_name: name.to_owned(),
            };
            return Err(to_py(py, &error.into()));
        }
        self.with_graph(|graph| {
            graph.add_view(GraphView {
                name: GraphName::unqualified(parts),
                persisted: false,
                properties: BTreeMap::new(),
                comment: comment.filter(|c| !c.is_empty()),
                location: source(location),
            });
        });
        Ok(())
    }

    /// Registers a sink.
    fn register_sink(
        &self,
        py: Python<'_>,
        name: &str,
        format: String,
        options: BTreeMap<String, String>,
        location: Location,
    ) -> PyResult<()> {
        let parts = parse_name(name, &self.session.parser_options()).map_err(|e| to_py(py, &e))?;
        self.with_graph(|graph| {
            graph.add_sink(GraphSink {
                name: GraphName::unqualified(parts),
                format,
                options,
                location: source(location),
            });
        });
        Ok(())
    }

    /// Registers a flow whose query is a Python function. The function is not called: the engine
    /// refuses client code when the pipeline is deployed, before anything is stored.
    fn register_function_flow(
        &self,
        py: Python<'_>,
        name: &str,
        target: &str,
        sql_conf: BTreeMap<String, String>,
        location: Location,
    ) -> PyResult<()> {
        let parser = self.session.parser_options();
        self.with_graph(|graph| {
            let (name, target) = graph.flow_names(name, target, &parser)?;
            let scope = graph.scope().clone();
            graph.add_flow(GraphFlow {
                name,
                target,
                query: FlowQuery::Connect {
                    relation: Vec::new(),
                    spark_version: String::new(),
                },
                scope,
                sql_conf,
                location: source(location),
            });
            Ok(())
        })
        .map_err(|e| to_py(py, &e))
    }

    /// Deploys the graph and, unless `dry`, runs it: the plan, and the run's id and status.
    ///
    /// The GIL is released while the engine works. `on_event(member, message)` is called for each
    /// event; an exception it raises, like Ctrl-C, cancels the run and is raised here.
    #[expect(
        clippy::too_many_arguments,
        reason = "one parameter per argument of the Python call"
    )]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "a Python list arrives as an owned vector"
    )]
    fn start<'py>(
        &self,
        py: Python<'py>,
        refresh: Vec<String>,
        full_refresh: Vec<String>,
        full_refresh_all: bool,
        dry: bool,
        force: bool,
        on_event: Option<Py<PyAny>>,
    ) -> PyResult<Started<'py>> {
        crate::udf::runtime::refuse_inside_udf(py)?;
        let start = self
            .with_graph(|graph| {
                let selection = RunSelection::new(
                    full_refresh_all,
                    &refresh,
                    &full_refresh,
                    graph.scope(),
                    &self.session.parser_options(),
                )?;
                PipelineStart::new(&graph.finish()?, self.spec.storage.clone(), selection, dry)
            })
            .map_err(|e| to_py(py, &e))?
            .by_hand()
            .named(Some(self.spec.name.clone()))
            .forced(force);

        let raised: Arc<Mutex<Option<PyErr>>> = Arc::default();
        let slot = Arc::clone(&raised);
        let mut events = move |event: RunEvent| {
            if let Some(callback) = &on_event {
                let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
                if slot.is_none() {
                    *slot = call_event(callback, event).err();
                }
            }
        };
        let (plan, run) = {
            let mut waiter = Waiter::new();
            // Dropped on every way out of this block, which cancels a run that has not ended.
            let mut work = pin!(start.run(&self.session, &mut events));
            loop {
                let done = py.detach(|| waiter.step(work.as_mut(), Some(SIGNAL_POLL)));
                let error = raised.lock().unwrap_or_else(PoisonError::into_inner).take();
                if let Some(error) = error {
                    return Err(error);
                }
                match done {
                    Some(result) => break result.map_err(|e| to_py(py, &e))?,
                    None => py.check_signals()?,
                }
            }
        };
        let run = run.map(|PipelineRun { run_id, status, .. }| (run_id, status.as_str()));
        Ok((plan_dict(py, &plan)?, run))
    }
}

fn call_event(callback: &Py<PyAny>, event: RunEvent) -> PyResult<()> {
    let member = event.member.as_deref().map(shown);
    Python::attach(|py| callback.call1(py, (member, event.message)).map(drop))
}

/// The pipelines stored for a session's catalog: what `session.pipelines` calls.
#[pyclass(name = "PipelineStore", module = "krishiv._native", frozen)]
pub(crate) struct PyPipelineStore {
    session: Session,
}

impl fmt::Debug for PyPipelineStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PyPipelineStore").finish_non_exhaustive()
    }
}

#[pymethods]
impl PyPipelineStore {
    #[new]
    fn new(session: &PySession) -> Self {
        Self {
            session: session.session().clone(),
        }
    }

    /// The pipelines the caller may see.
    fn list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let all = block_on(py, self.session.pipelines().list())?;
        let rows = all
            .iter()
            .map(|s| status_dict(py, s))
            .collect::<PyResult<Vec<_>>>()?;
        PyList::new(py, rows)
    }

    /// One pipeline; `by` is `storage`, `name` or `id`.
    fn status<'py>(
        &self,
        py: Python<'py>,
        by: &str,
        value: String,
    ) -> PyResult<Bound<'py, PyDict>> {
        let key = key(by, value)?;
        let status = block_on(py, self.session.pipelines().status(&key))?;
        status_dict(py, &status)
    }

    /// The newest `limit` runs of a pipeline, newest first.
    fn runs<'py>(
        &self,
        py: Python<'py>,
        by: &str,
        value: String,
        limit: usize,
    ) -> PyResult<Bound<'py, PyList>> {
        let key = key(by, value)?;
        let runs = block_on(py, self.session.pipelines().runs(&key, limit))?;
        let rows = runs
            .iter()
            .map(|r| run_dict(py, r))
            .collect::<PyResult<Vec<_>>>()?;
        PyList::new(py, rows)
    }

    /// Cancels the pipeline's run and stops the pipeline.
    fn stop(&self, py: Python<'_>, by: &str, value: String) -> PyResult<()> {
        let key = key(by, value)?;
        block_on(py, self.session.pipelines().stop(&key)).map(drop)
    }

    /// Keeps a pipeline from starting new runs.
    fn pause(&self, py: Python<'_>, by: &str, value: String) -> PyResult<()> {
        let key = key(by, value)?;
        block_on(py, self.session.pipelines().pause(&key)).map(drop)
    }

    /// Lets a paused or stopped pipeline run again.
    fn resume(&self, py: Python<'_>, by: &str, value: String) -> PyResult<()> {
        let key = key(by, value)?;
        block_on(py, self.session.pipelines().resume(&key)).map(drop)
    }
}

/// A dataset's name as text: a part is in backticks only when it needs them.
fn shown(parts: &[String]) -> String {
    let quoted = parts.iter().map(|p| quote_if_needed(p, NameRule::Spark4));
    quoted.collect::<Vec<_>>().join(".")
}

fn key(by: &str, value: String) -> PyResult<PipelineKey> {
    match by {
        "storage" => Ok(PipelineKey::Storage(value)),
        "name" => Ok(PipelineKey::Name(value)),
        "id" => Ok(PipelineKey::Id(value)),
        other => Err(PyValueError::new_err(format!("no pipeline key: {other}"))),
    }
}

fn source((file, line): Location) -> SourceLocation {
    SourceLocation { file, line }
}

fn struct_of(json: &str) -> Result<StructType, KrishivError> {
    match DataType::from_json(json)? {
        DataType::Struct(schema) => Ok(schema),
        other => Err(InvalidSchemaNonStructType {
            input_schema: format!("\"{json}\""),
            data_type: format!("\"{}\"", other.sql()),
        }
        .into()),
    }
}

/// The exception of a spec file error: `pyspark.pipelines`' class for one it has, `ValueError` for a
/// file that is no spec, `OSError` for one that cannot be read.
fn spec_error(py: Python<'_>, error: SpecError) -> PyErr {
    let text = error.to_string();
    match error {
        SpecError::Definition(error) => to_py(py, &error),
        SpecError::Refused {
            class,
            parameters,
            message,
        } => {
            let built = py
                .import("krishiv.errors")
                .and_then(|m| m.getattr("_from_native"))
                .and_then(|f| f.call1((class, None::<&str>, message, parameters)));
            match built {
                Ok(exception) => PyErr::from_value(exception),
                Err(cause) => {
                    // Keep why the conversion failed (a bug in `krishiv.errors`) as the cause.
                    let error = PyRuntimeError::new_err(text);
                    error.set_cause(py, Some(cause));
                    error
                }
            }
        }
        SpecError::Io { path, source } => match source.raw_os_error() {
            // With an errno, Python picks the class: `FileNotFoundError`, `PermissionError`, ...
            Some(code) => PyOSError::new_err((code, source.to_string(), path)),
            None => PyOSError::new_err(text),
        },
        SpecError::Malformed { .. } => PyValueError::new_err(text),
    }
}

fn auto_cdc_dict<'py>(py: Python<'py>, flow: &AutoCdcPlan) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    let scd_type = match flow.scd_type {
        ScdType::Type1 => 1,
        ScdType::Type2 => 2,
    };
    dict.set_item("scd_type", scd_type)?;
    dict.set_item("helper_table", shown(&flow.helper_table))?;
    dict.set_item("keys", flow.keys.clone())?;
    let sequence_by = match &flow.sequence_by {
        CdcExpr::Sql(text) => Some(text.as_str()),
        CdcExpr::Connect { .. } => None,
    };
    dict.set_item("sequence_by", sequence_by)?;
    Ok(dict)
}

fn plan_dict<'py>(py: Python<'py>, plan: &DeployPlan) -> PyResult<Bound<'py, PyDict>> {
    let members = PyList::empty(py);
    for member in &plan.members {
        let row = PyDict::new(py);
        row.set_item("name", shown(&member.name))?;
        row.set_item("change", member.class.as_str())?;
        row.set_item("decision", member.decision.map(Decision::as_str))?;
        row.set_item("effect", member.effect.as_str())?;
        row.set_item("refresh_reasons", member.refresh_reasons.clone())?;
        row.set_item("lints", member.lints.clone())?;
        let schema = member.schema.clone().map(|s| DataType::Struct(s).json());
        row.set_item("schema", schema)?;
        row.set_item("downstream", member.downstream)?;
        row.set_item("user_code", member.user_code)?;
        row.set_item("auto_cdc", member.auto_cdc)?;
        let flow = member.auto_cdc_flow.as_ref();
        row.set_item(
            "auto_cdc_flow",
            flow.map(|f| auto_cdc_dict(py, f)).transpose()?,
        )?;
        row.set_item("check_actions", member.check_actions.clone())?;
        row.set_item("connections", member.connections.clone())?;
        members.append(row)?;
    }
    let dict = PyDict::new(py);
    dict.set_item("pipeline_id", plan.pipeline_id.as_deref())?;
    dict.set_item("version", plan.version)?;
    dict.set_item("members", members)?;
    Ok(dict)
}

fn status_dict<'py>(py: Python<'py>, status: &PipelineStatus) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("pipeline_id", &status.pipeline_id)?;
    dict.set_item("name", &status.name)?;
    dict.set_item("storage", status.storage.as_deref())?;
    dict.set_item("owner", &status.owner)?;
    dict.set_item("state", status.state.as_str())?;
    dict.set_item("awaiting_owner", status.awaiting_owner)?;
    dict.set_item("version", status.version)?;
    dict.set_item("graph_fingerprint", &status.graph_fingerprint)?;
    dict.set_item("members", status.members)?;
    dict.set_item("updated_at", status.updated_at)?;
    let last = status
        .last_run
        .as_ref()
        .map(|r| run_dict(py, r))
        .transpose()?;
    dict.set_item("last_run", last)?;
    dict.set_item("last_epoch", status.last_epoch)?;
    let stale: Vec<String> = status.stale_members.iter().map(|m| shown(m)).collect();
    dict.set_item("stale_members", stale)?;
    Ok(dict)
}

fn run_dict<'py>(py: Python<'py>, run: &RunRecord) -> PyResult<Bound<'py, PyDict>> {
    let members = PyList::empty(py);
    for member in &run.members {
        let row = PyDict::new(py);
        row.set_item("member", shown(&member.member))?;
        row.set_item("status", member.status.as_str())?;
        row.set_item("refresh_id", member.refresh_id.as_deref())?;
        row.set_item("error_class", member.error_class.as_deref())?;
        row.set_item("refresh_kind", member.refresh_kind.map(RefreshKind::as_str))?;
        row.set_item("refresh_reasons", &member.refresh_reasons)?;
        row.set_item("downstream", member.downstream)?;
        members.append(row)?;
    }
    let dict = PyDict::new(py);
    dict.set_item("run_id", &run.run_id)?;
    dict.set_item("pipeline_id", &run.pipeline_id)?;
    dict.set_item("version", run.version)?;
    dict.set_item("trigger", run.trigger.as_str())?;
    dict.set_item("triggered_by", &run.triggered_by)?;
    dict.set_item("run_as", &run.run_as)?;
    dict.set_item("started_at", run.started_at)?;
    dict.set_item("ended_at", run.ended_at)?;
    dict.set_item("status", run.status.as_str())?;
    dict.set_item("error_class", run.error_class.as_deref())?;
    dict.set_item("sqlstate", run.sqlstate.as_deref())?;
    dict.set_item("epoch", run.epoch)?;
    dict.set_item("members", members)?;
    Ok(dict)
}
