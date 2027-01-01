# SPDX-License-Identifier: Apache-2.0
"""Declarative pipelines: ``pyspark.pipelines``'s decorators, and the calls that run a pipeline in this process.

A definition file imports this module as it would ``pyspark.pipelines``::

    from krishiv import pipelines as dp


    @dp.materialized_view
    def daily(): ...

and ``spark.pipelines`` (a :class:`Pipelines`) loads and runs it::

    pipeline = spark.pipelines.load("spark-pipeline.yml")
    run = pipeline.run()
    if run.status != "succeeded":
        ...

A file that imports ``pyspark.pipelines`` instead loads too, when PySpark is installed.

The embedded engine runs the members that SQL files define. It refuses a member defined by a Python function
when the pipeline is planned, before anything is stored.
"""

from __future__ import annotations

import builtins
import contextlib
import functools
import importlib.util
import inspect
import sys
import threading
import traceback
from abc import ABC, abstractmethod
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any, Literal, overload

from krishiv import _native
from krishiv.errors import (
    PySparkException,
    PySparkRuntimeError,
    PySparkTypeError,
    not_expected_type,
    unsupported_feature,
)
from krishiv.sql.types import StructType

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Mapping, Sequence

    from krishiv.sql.column import Column
    from krishiv.sql.dataframe import DataFrame
    from krishiv.sql.session import SparkSession

    QueryFunction = Callable[[], DataFrame]

__all__ = [
    "AutoCdcPlan",
    "MemberPlan",
    "MemberRun",
    "Pipeline",
    "PipelineEvent",
    "PipelinePlan",
    "PipelineRun",
    "PipelineStatus",
    "Pipelines",
    "RunRecord",
    "append_flow",
    "create_auto_cdc_flow",
    "create_sink",
    "create_streaming_table",
    "materialized_view",
    "table",
    "temporary_view",
]


# --- What a definition registers -------------------------------------------------------------------------


@dataclass(frozen=True)
class _Location:
    filename: str
    line_number: int | None


@dataclass(frozen=True)
class _Output:
    name: str
    comment: str | None
    source_code_location: _Location


@dataclass(frozen=True)
class _Table(_Output):
    table_properties: Mapping[str, str]
    partition_cols: list[str] | None
    cluster_by: list[str] | None
    schema: StructType | str | None
    format: str | None


class _MaterializedView(_Table):
    pass


class _StreamingTable(_Table):
    pass


class _TemporaryView(_Output):
    pass


@dataclass(frozen=True)
class _Sink(_Output):
    format: str
    options: Mapping[str, str]


@dataclass(frozen=True)
class _Flow:
    name: str
    target: str
    spark_conf: Mapping[str, str]
    source_code_location: _Location
    func: QueryFunction


class _Registry(ABC):
    """Where the decorators put what they define."""

    @abstractmethod
    def register_output(self, output: Any) -> None: ...

    @abstractmethod
    def register_flow(self, flow: Any) -> None: ...

    @abstractmethod
    def register_auto_cdc_flow(self, flow: Any) -> None: ...


_registry: ContextVar[_Registry | None] = ContextVar("krishiv_pipeline_registry", default=None)


def _active_registry() -> _Registry:
    registry = _registry.get()
    if registry is None:
        raise PySparkRuntimeError(
            errorClass="GRAPH_ELEMENT_DEFINED_OUTSIDE_OF_DECLARATIVE_PIPELINE", messageParameters={}
        )
    return registry


class _GraphRegistry(_Registry):
    """Puts definitions into the engine's graph. It reads them by attribute and class name, so it takes
    PySpark's own definition objects as well as this module's."""

    def __init__(self, graph: _native.PipelineGraph) -> None:
        self._graph = graph

    def register_output(self, output: Any) -> None:
        kind = type(output).__name__.removeprefix("_")
        location = _native_location(output)
        if kind in ("MaterializedView", "StreamingTable"):
            schema = output.schema
            if schema is not None:
                schema = (schema, False) if isinstance(schema, str) else (schema.json(), True)
            self._graph.register_table(
                output.name,
                kind == "StreamingTable",
                output.comment,
                schema,
                output.format,
                output.partition_cols or [],
                output.cluster_by or [],
                dict(output.table_properties),
                location,
            )
        elif kind == "TemporaryView":
            self._graph.register_temporary_view(output.name, output.comment, location)
        elif kind == "Sink":
            self._graph.register_sink(output.name, output.format, dict(output.options), location)
        else:
            raise PySparkTypeError(
                errorClass="UNSUPPORTED_PIPELINES_DATASET_TYPE", messageParameters={"dataset_type": kind}
            )

    def register_flow(self, flow: Any) -> None:
        self._graph.register_function_flow(flow.name, flow.target, dict(flow.spark_conf), _native_location(flow))

    def register_auto_cdc_flow(self, flow: Any) -> None:
        raise unsupported_feature("pipelines.create_auto_cdc_flow")


def _native_location(definition: Any) -> tuple[str | None, int | None]:
    location = definition.source_code_location
    return location.filename, location.line_number


# --- The decorators of pyspark.pipelines -----------------------------------------------------------------


def _caller() -> _Location:
    """The line that called the public function this is called from."""
    # The last two frames are this function and that public function.
    frame = traceback.extract_stack(inspect.currentframe(), limit=3)[0]
    return _Location(frame.filename, frame.lineno)


def _check_str(arg_name: str, value: object) -> None:
    if type(value) is not str:
        raise not_expected_type(arg_name, "str", value)


def _check_dict(arg_name: str, value: object) -> None:
    if value is not None and not isinstance(value, dict):
        raise not_expected_type(arg_name, "dict", value)


def _check_str_list(arg_name: str, value: object) -> None:
    if value is not None and not (isinstance(value, list) and all(isinstance(item, str) for item in value)):
        raise not_expected_type(arg_name, "list[str]", value)


def _check_str_or_column(arg_name: str, value: object) -> None:
    from krishiv.sql.column import Column

    if not isinstance(value, (str, Column)):
        raise not_expected_type(arg_name, "str or Column", value)


def _check_columns(arg_name: str, value: object) -> None:
    from krishiv.sql.column import Column

    expected = "list[str] or list[Column]"
    if not isinstance(value, list):
        raise not_expected_type(arg_name, expected, value)
    for column in value:
        if not isinstance(column, (str, Column)):
            raise not_expected_type(arg_name, expected, column)


def _check_stored(
    name: str | None,
    table_properties: dict[str, str] | None,
    partition_cols: list[str] | None,
    cluster_by: list[str] | None,
) -> None:
    if name is not None:
        _check_str("name", name)
    _check_dict("table_properties", table_properties)
    _check_str_list("partition_cols", partition_cols)
    _check_str_list("cluster_by", cluster_by)


def _check_decorated(decorated: object, decorator_name: str) -> None:
    if not callable(decorated):
        raise PySparkTypeError(
            errorClass="DECORATOR_ARGUMENT_NOT_CALLABLE",
            messageParameters={
                "decorator_name": decorator_name,
                "example_usage": f"@{decorator_name}(name='{decorator_name}_a')",
            },
        )


def _function_name(function: QueryFunction) -> str:
    # As PySpark: a callable without a name is an AttributeError.
    return function.__name__  # ty: ignore[unresolved-attribute]


def append_flow(
    *,
    target: str,
    name: str | None = None,
    spark_conf: dict[str, str] | None = None,
) -> Callable[[QueryFunction], None]:
    """Defines a flow that appends the decorated function's rows to ``target``.

    ``name`` defaults to the function's name; ``spark_conf`` is set while the flow runs."""
    if name is not None:
        _check_str("name", name)
    location = _caller()

    def outer(func: QueryFunction) -> None:
        flow_name = name if name is not None else _function_name(func)
        _active_registry().register_flow(_Flow(flow_name, target, spark_conf or {}, location, func))

    return outer


@overload
def table(query_function: QueryFunction) -> None: ...


@overload
def table(
    *,
    query_function: None = None,
    name: str | None = None,
    comment: str | None = None,
    spark_conf: dict[str, str] | None = None,
    table_properties: dict[str, str] | None = None,
    partition_cols: list[str] | None = None,
    cluster_by: list[str] | None = None,
    schema: StructType | str | None = None,
    format: str | None = None,
) -> Callable[[QueryFunction], None]: ...


def table(
    query_function: QueryFunction | None = None,
    *,
    name: str | None = None,
    comment: str | None = None,
    spark_conf: dict[str, str] | None = None,
    table_properties: dict[str, str] | None = None,
    partition_cols: list[str] | None = None,
    cluster_by: list[str] | None = None,
    schema: StructType | str | None = None,
    format: str | None = None,
) -> Callable[[QueryFunction], None] | None:
    """Defines a streaming table and the flow that fills it with the decorated function's streaming rows."""
    _check_stored(name, table_properties, partition_cols, cluster_by)
    location = _caller()

    def outer(decorated: QueryFunction) -> None:
        _check_decorated(decorated, "table")
        resolved = name or _function_name(decorated)
        registry = _active_registry()
        registry.register_output(
            _StreamingTable(
                resolved, comment, location, table_properties or {}, partition_cols, cluster_by, schema, format
            )
        )
        registry.register_flow(_Flow(resolved, resolved, spark_conf or {}, location, decorated))

    if query_function is None:
        return outer
    outer(query_function)
    return None


@overload
def materialized_view(query_function: QueryFunction) -> None: ...


@overload
def materialized_view(
    *,
    query_function: None = None,
    name: str | None = None,
    comment: str | None = None,
    spark_conf: dict[str, str] | None = None,
    table_properties: dict[str, str] | None = None,
    partition_cols: list[str] | None = None,
    cluster_by: list[str] | None = None,
    schema: StructType | str | None = None,
    format: str | None = None,
) -> Callable[[QueryFunction], None]: ...


def materialized_view(
    query_function: QueryFunction | None = None,
    *,
    name: str | None = None,
    comment: str | None = None,
    spark_conf: dict[str, str] | None = None,
    table_properties: dict[str, str] | None = None,
    partition_cols: list[str] | None = None,
    cluster_by: list[str] | None = None,
    schema: StructType | str | None = None,
    format: str | None = None,
) -> Callable[[QueryFunction], None] | None:
    """Defines a materialized view of the decorated function's rows."""
    _check_stored(name, table_properties, partition_cols, cluster_by)
    location = _caller()

    def outer(decorated: QueryFunction) -> None:
        _check_decorated(decorated, "materialized_view")
        resolved = name or _function_name(decorated)
        registry = _active_registry()
        registry.register_output(
            _MaterializedView(
                resolved, comment, location, table_properties or {}, partition_cols, cluster_by, schema, format
            )
        )
        registry.register_flow(_Flow(resolved, resolved, spark_conf or {}, location, decorated))

    if query_function is None:
        return outer
    outer(query_function)
    return None


@overload
def temporary_view(query_function: QueryFunction) -> None: ...


@overload
def temporary_view(
    *,
    query_function: None = None,
    name: str | None = None,
    comment: str | None = None,
    spark_conf: dict[str, str] | None = None,
) -> Callable[[QueryFunction], None]: ...


def temporary_view(
    query_function: QueryFunction | None = None,
    *,
    name: str | None = None,
    comment: str | None = None,
    spark_conf: dict[str, str] | None = None,
) -> Callable[[QueryFunction], None] | None:
    """Defines a view that only the pipeline's other members see. It is not stored."""
    if name is not None:
        _check_str("name", name)
    location = _caller()

    def outer(decorated: QueryFunction) -> None:
        _check_decorated(decorated, "temporary_view")
        resolved = name or _function_name(decorated)
        registry = _active_registry()
        registry.register_output(_TemporaryView(resolved, comment, location))
        registry.register_flow(_Flow(resolved, resolved, spark_conf or {}, location, decorated))

    if query_function is None:
        return outer
    outer(query_function)
    return None


def create_streaming_table(
    name: str,
    *,
    comment: str | None = None,
    table_properties: dict[str, str] | None = None,
    partition_cols: list[str] | None = None,
    cluster_by: list[str] | None = None,
    schema: StructType | str | None = None,
    format: str | None = None,
) -> None:
    """Defines a streaming table without a flow; :func:`append_flow` adds the flows that fill it."""
    _check_str("name", name)
    _check_stored(None, table_properties, partition_cols, cluster_by)
    _active_registry().register_output(
        _StreamingTable(name, comment, _caller(), table_properties or {}, partition_cols, cluster_by, schema, format)
    )


def create_sink(name: str, format: str, options: dict[str, str] | None = None) -> None:
    """Defines a sink that flows can write to: a streaming ``format`` and its ``options``."""
    _check_str("name", name)
    _check_str("format", format)
    _check_dict("options", options)
    _active_registry().register_output(_Sink(name, None, _caller(), format, options or {}))


def create_auto_cdc_flow(
    target: str,
    source: str,
    keys: list[str] | list[Column],
    sequence_by: str | Column,
    apply_as_deletes: str | Column | None = None,
    column_list: list[str] | list[Column] | None = None,
    except_column_list: list[str] | list[Column] | None = None,
    stored_as_scd_type: Literal[1, "1"] | None = None,
    name: str | None = None,
) -> None:
    """Not supported yet: checks its arguments as PySpark does, then raises ``KRISHIV_UNSUPPORTED_FEATURE``."""
    _check_str("target", target)
    _check_str("source", source)
    if name is not None:
        _check_str("name", name)
    _check_columns("keys", keys)
    if column_list is not None:
        _check_columns("column_list", column_list)
    if except_column_list is not None:
        _check_columns("except_column_list", except_column_list)
    _check_str_or_column("sequence_by", sequence_by)
    if apply_as_deletes is not None:
        _check_str_or_column("apply_as_deletes", apply_as_deletes)
    if stored_as_scd_type is not None and str(stored_as_scd_type) != "1":
        raise not_expected_type("stored_as_scd_type", "Literal[1, '1']", stored_as_scd_type)
    _active_registry().register_auto_cdc_flow(None)


# --- Loading definitions ---------------------------------------------------------------------------------

_loading: ContextVar[bool] = ContextVar("krishiv_pipeline_loading", default=False)
_guard_lock = threading.Lock()
_guards_installed = False


def _install_mutation_guards() -> None:
    """Makes the calls that change a session fail while definitions load, as PySpark does.

    PySpark swaps the methods for the time of the load. These wrappers stay, and look at a context variable:
    other threads keep using their sessions during a load."""
    global _guards_installed

    from krishiv.sql.conf import RuntimeConfig
    from krishiv.sql.dataframe import DataFrame
    from krishiv.sql.session import Catalog
    from krishiv.sql.udf import UDFRegistration

    guarded: tuple[tuple[type, str, str, str], ...] = (
        (RuntimeConfig, "RuntimeConf", "_before_set", "SET_RUNTIME_CONF"),
        (Catalog, "Catalog", "setCurrentCatalog", "SET_CURRENT_CATALOG"),
        (Catalog, "Catalog", "setCurrentDatabase", "SET_CURRENT_DATABASE"),
        (Catalog, "Catalog", "dropTempView", "DROP_TEMP_VIEW"),
        (Catalog, "Catalog", "dropGlobalTempView", "DROP_GLOBAL_TEMP_VIEW"),
        (DataFrame, "DataFrame", "createTempView", "CREATE_TEMP_VIEW"),
        (DataFrame, "DataFrame", "createOrReplaceTempView", "CREATE_OR_REPLACE_TEMP_VIEW"),
        (DataFrame, "DataFrame", "createGlobalTempView", "CREATE_GLOBAL_TEMP_VIEW"),
        (DataFrame, "DataFrame", "createOrReplaceGlobalTempView", "CREATE_OR_REPLACE_GLOBAL_TEMP_VIEW"),
        (UDFRegistration, "UDFRegistration", "register", "REGISTER_UDF"),
        (UDFRegistration, "UDFRegistration", "registerJavaFunction", "REGISTER_JAVA_UDF"),
        (UDFRegistration, "UDFRegistration", "registerJavaUDAF", "REGISTER_JAVA_UDAF"),
    )
    with _guard_lock:
        if _guards_installed:
            return
        for cls, shown, method, sub_class in guarded:
            setattr(
                cls, method, _guarded(getattr(cls, method), f"'{shown}.{method.removeprefix('_before_')}'", sub_class)
            )
        _guards_installed = True


def _guarded(method: Callable[..., Any], shown: str, sub_class: str) -> Callable[..., Any]:
    @functools.wraps(method)
    def call(*args: Any, **kwargs: Any) -> Any:
        if _loading.get():
            raise PySparkException(
                errorClass=f"SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.{sub_class}",
                messageParameters={"method": shown},
            )
        return method(*args, **kwargs)

    return call


@contextlib.contextmanager
def _registering(registry: _Registry) -> Generator[None, None, None]:
    """Sends the decorators' definitions, this module's and PySpark's, to ``registry``."""
    _install_mutation_guards()
    with contextlib.ExitStack() as stack:
        try:
            from pyspark.pipelines.graph_element_registry import (  # ty: ignore[unresolved-import]
                graph_element_registration_context,
            )
        except ImportError:
            pass  # Without PySpark no file can import its decorators.
        else:
            stack.enter_context(graph_element_registration_context(registry))
        stack.callback(_registry.reset, _registry.set(registry))
        stack.callback(_loading.reset, _loading.set(True))
        yield


def _execute(path: Path, session: SparkSession) -> None:
    # The prefix keeps a file named like a library from replacing it in `sys.modules`.
    name = f"__krishiv_pipeline__{path.stem}"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise _unsupported_extension(path)
    module = importlib.util.module_from_spec(spec)
    module.__dict__["spark"] = session
    # `dataclass` and others look the defining module up in `sys.modules`.
    previous = sys.modules.get(name)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        if previous is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = previous


def _unsupported_extension(path: Path) -> PySparkException:
    return PySparkException(
        errorClass="PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION", messageParameters={"file_path": str(path)}
    )


# --- What the calls return -------------------------------------------------------------------------------


@dataclass(frozen=True)
class AutoCdcPlan:
    """The AUTO CDC flow that writes a member of a pipeline."""

    #: 1 keeps the newest state of each key, 2 its history.
    scd_type: int
    #: The second table the flow makes and writes, beside the member.
    helper_table: str
    keys: list[str]
    #: The SQL text that orders the changes of a key; ``None`` when it was not given as text.
    sequence_by: str | None


@dataclass(frozen=True)
class MemberPlan:
    """What a run would do with one member of a pipeline."""

    name: str
    change: str
    decision: str | None
    effect: str
    refresh_reasons: list[str]
    lints: list[str]
    schema: StructType | None
    #: Not one of the datasets asked for: a run updates it because it reads one of them.
    downstream: bool
    #: It runs a function or a data source a user wrote, directly or in a view it reads.
    user_code: bool
    #: An AUTO CDC flow writes it.
    auto_cdc: bool
    #: That flow; ``None`` without one, or when nothing is known of the member.
    auto_cdc_flow: AutoCdcPlan | None
    #: The actions of the checks its table properties declare. The checks are not evaluated yet.
    check_actions: list[str]
    #: What it uses outside the catalog: formats read by path, the format of a sink, scopes of secrets.
    connections: list[str]


@dataclass(frozen=True)
class PipelinePlan:
    """What a pipeline's definitions change, member by member (:meth:`Pipeline.dry_run`)."""

    pipeline_id: str | None
    #: The deployed version; ``None`` when nothing was deployed yet, as in a first dry run.
    version: int | None
    members: list[MemberPlan]


@dataclass(frozen=True)
class PipelineRun:
    """An ended run. ``status`` is ``succeeded``, or says how it ended: a failed run does not raise."""

    run_id: str
    status: str
    plan: PipelinePlan


@dataclass(frozen=True)
class PipelineEvent:
    """One line of a run's progress. ``member`` is ``None`` for an event of the whole run."""

    member: str | None
    message: str

    def __str__(self) -> str:
        return self.message


@dataclass(frozen=True)
class PipelineStatus:
    """A stored pipeline. ``updated_at`` is in microseconds since the epoch."""

    pipeline_id: str
    name: str
    storage: str | None
    owner: str
    state: str
    awaiting_owner: bool
    version: int
    graph_fingerprint: str
    members: int
    updated_at: int
    last_run: RunRecord | None
    last_epoch: int | None
    stale_members: list[str]


@dataclass(frozen=True)
class MemberRun:
    """How one member did in a run."""

    member: str
    status: str
    refresh_id: str | None
    error_class: str | None
    #: Not one of the datasets asked for: the run updated it because it reads one of them, or because an
    #: earlier run left it behind.
    downstream: bool
    #: What the refresh was: ``initial``, ``incremental`` or ``full``; ``None`` when the run's record does not say.
    refresh_kind: str | None = None
    #: Why, when it was not a first or an ordinary refresh, for example ``full_refresh_requested``.
    refresh_reasons: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RunRecord:
    """A run in a pipeline's history. ``started_at`` and ``ended_at`` are in milliseconds since the epoch."""

    run_id: str
    pipeline_id: str
    version: int
    trigger: str
    triggered_by: str
    run_as: str
    started_at: int
    ended_at: int | None
    status: str
    error_class: str | None
    sqlstate: str | None
    epoch: int | None
    members: list[MemberRun]


def _plan(native: dict[str, Any]) -> PipelinePlan:
    rows: list[dict[str, Any]] = [
        {**member, "schema": _schema(member["schema"]), "auto_cdc_flow": _auto_cdc(member["auto_cdc_flow"])}
        for member in native["members"]
    ]
    members = [MemberPlan(**row) for row in rows]
    fields: dict[str, Any] = {**native, "members": members}
    return PipelinePlan(**fields)


def _auto_cdc(native: dict[str, Any] | None) -> AutoCdcPlan | None:
    return None if native is None else AutoCdcPlan(**native)


def _schema(json_text: str | None) -> StructType | None:
    import json

    return None if json_text is None else StructType.fromJson(json.loads(json_text))


def _record(native: dict[str, Any]) -> RunRecord:
    fields: dict[str, Any] = {**native, "members": [MemberRun(**member) for member in native["members"]]}
    return RunRecord(**fields)


def _status(native: dict[str, Any]) -> PipelineStatus:
    last = native["last_run"]
    fields: dict[str, Any] = {**native, "last_run": None if last is None else _record(last)}
    return PipelineStatus(**fields)


# --- The calls -------------------------------------------------------------------------------------------


class Pipeline:
    """A pipeline's definitions, made by :meth:`Pipelines.load` or :meth:`Pipelines.define`."""

    def __init__(self, session: SparkSession, graph: _native.PipelineGraph) -> None:
        self._session = session
        self._graph = graph
        self._registry = _GraphRegistry(graph)

    def __repr__(self) -> str:
        return f"Pipeline(name={self.name!r}, storage={self.storage!r})"

    @property
    def name(self) -> str:
        """The pipeline's name."""
        return self._graph.name

    @property
    def storage(self) -> str:
        """The storage root: what identifies the pipeline between runs."""
        return self._graph.storage

    def sql(self, text: str, name: str = "<sql>") -> Pipeline:
        """Adds the definitions of a SQL text; errors show ``name`` as its file. Returns this pipeline."""
        self._graph.register_sql(name, text)
        return self

    def register(self, definitions: str | Path | ModuleType | Callable[[], object]) -> Pipeline:
        """Adds definitions and returns this pipeline.

        ``definitions`` is the path of a ``.py`` or ``.sql`` file, a module, whose file runs again for this
        pipeline, or a function without arguments that calls the decorators, which suits a notebook."""
        if isinstance(definitions, ModuleType):
            if definitions.__file__ is None:
                raise ValueError(f"the module {definitions.__name__} has no file to run")
            definitions = definitions.__file__
        if isinstance(definitions, (str, Path)):
            path = Path(definitions)
            self._register_file(path, str(definitions), is_sql=path.suffix == ".sql")
        else:
            with _registering(self._registry):
                definitions()
        return self

    def _register_file(self, path: Path, shown: str, *, is_sql: bool) -> None:
        if is_sql:
            self._graph.register_sql(shown, path.read_text(encoding="utf-8"))
        elif path.suffix == ".py":
            with _registering(self._registry):
                _execute(path, self._session)
        else:
            raise _unsupported_extension(path)

    def dry_run(
        self,
        *,
        refresh: Sequence[str] = (),
        full_refresh: Sequence[str] = (),
        full_refresh_all: bool = False,
    ) -> PipelinePlan:
        """Checks the definitions and returns what a run would do. Stores and refreshes nothing."""
        plan, _ = self._start(refresh, full_refresh, full_refresh_all, dry=True, force=False, on_event=None)
        return plan

    def run(
        self,
        *,
        refresh: Sequence[str] = (),
        full_refresh: Sequence[str] = (),
        full_refresh_all: bool = False,
        force: bool = False,
        on_event: Callable[[PipelineEvent], object] | None = None,
    ) -> PipelineRun:
        """Stores the definitions, refreshes the members and waits for the end of the run.

        ``refresh`` and ``full_refresh`` name the members to refresh, with every member that reads them; by
        default all are. ``full_refresh`` and ``full_refresh_all`` compute a member again from nothing.
        ``on_event`` gets each :class:`PipelineEvent`.

        A run that fails is returned: look at its ``status``. Ctrl-C, or an exception ``on_event`` raises,
        cancels the run; the pipeline is not paused."""
        plan, run = self._start(refresh, full_refresh, full_refresh_all, dry=False, force=force, on_event=on_event)
        if run is None:
            raise RuntimeError("the engine returned no run")
        run_id, status = run
        return PipelineRun(run_id, status, plan)

    def _start(
        self,
        refresh: Sequence[str],
        full_refresh: Sequence[str],
        full_refresh_all: bool,
        *,
        dry: bool,
        force: bool,
        on_event: Callable[[PipelineEvent], object] | None,
    ) -> tuple[PipelinePlan, tuple[str, str] | None]:
        for arg_name, names in (("refresh", refresh), ("full_refresh", full_refresh)):
            # A lone string is a sequence of its letters.
            if isinstance(names, str):
                raise not_expected_type(arg_name, "list[str]", names)
        if full_refresh_all and (full_refresh or refresh):
            option = "--full_refresh" if full_refresh else "--refresh"
            raise PySparkException(
                errorClass="CONFLICTING_PIPELINE_REFRESH_OPTIONS", messageParameters={"conflicting_option": option}
            )
        callback = None if on_event is None else lambda member, message: on_event(PipelineEvent(member, message))
        plan, run = self._graph.start(list(refresh), list(full_refresh), full_refresh_all, dry, force, callback)
        return _plan(plan), run


class Pipelines:
    """``spark.pipelines``: loads pipelines, and shows, stops, pauses and resumes the stored ones.

    The calls on a stored pipeline take exactly one of ``storage=``, ``name=`` and ``pipeline_id=``."""

    def __init__(self, session: SparkSession) -> None:
        self._session = session

    def _store(self) -> _native.PipelineStore:
        return _native.PipelineStore(self._session._base_native)

    def load(self, path: str | Path = ".") -> Pipeline:
        """Loads a pipeline spec, or the one in the folder ``path``, and the definition files it lists.

        As in ``spark-pipelines run``, a Python file runs with ``spark`` defined and with the spec's folder as
        the current directory. That directory is the whole process's, so do not load while other threads use
        relative paths."""
        graph = _native.PipelineGraph.load(self._session._base_native, Path(path))
        pipeline = Pipeline(self._session, graph)
        with contextlib.chdir(graph.root):
            for file, shown, is_sql in graph.files():
                pipeline._register_file(file, shown, is_sql=is_sql)
        return pipeline

    def define(
        self,
        *,
        storage: str,
        name: str,
        catalog: str | None = None,
        database: str | None = None,
        configuration: Mapping[str, str] | None = None,
    ) -> Pipeline:
        """An empty pipeline, without a spec file; :meth:`Pipeline.register` and :meth:`Pipeline.sql` fill it."""
        return Pipeline(
            self._session,
            _native.PipelineGraph(
                self._session._base_native, storage, name, catalog, database, dict(configuration or {})
            ),
        )

    def list(self) -> builtins.list[PipelineStatus]:
        """The stored pipelines this session may see."""
        return [_status(row) for row in self._store().list()]

    def status(
        self, *, storage: str | None = None, name: str | None = None, pipeline_id: str | None = None
    ) -> PipelineStatus:
        """One stored pipeline."""
        return _status(self._store().status(*_key(storage, name, pipeline_id)))

    def runs(
        self,
        *,
        storage: str | None = None,
        name: str | None = None,
        pipeline_id: str | None = None,
        limit: int = 20,
    ) -> builtins.list[RunRecord]:
        """The last ``limit`` runs of a pipeline, the newest first."""
        return [_record(row) for row in self._store().runs(*_key(storage, name, pipeline_id), limit)]

    def stop(self, *, storage: str | None = None, name: str | None = None, pipeline_id: str | None = None) -> None:
        """Asks a pipeline's active run to stop, and returns once the request is recorded."""
        self._store().stop(*_key(storage, name, pipeline_id))

    def pause(self, *, storage: str | None = None, name: str | None = None, pipeline_id: str | None = None) -> None:
        """Pauses a pipeline: it does not run until :meth:`resume`."""
        self._store().pause(*_key(storage, name, pipeline_id))

    def resume(self, *, storage: str | None = None, name: str | None = None, pipeline_id: str | None = None) -> None:
        """Lets a paused or stopped pipeline run again."""
        self._store().resume(*_key(storage, name, pipeline_id))


def _key(storage: str | None, name: str | None, pipeline_id: str | None) -> tuple[str, str]:
    given = [(by, v) for by, v in (("storage", storage), ("name", name), ("id", pipeline_id)) if v is not None]
    if len(given) != 1:
        raise ValueError("give exactly one of storage, name and pipeline_id")
    return given[0]
