# SPDX-License-Identifier: Apache-2.0
"""Exceptions, shaped like ``pyspark.errors`` (Spark 4.2); no dependency on ``pyspark``.

Engine errors carry a Spark error class and SQLSTATE. The JVM exception type Spark
would have thrown is not carried, so :func:`_from_native` picks the class from the
error class and SQLSTATE (see :func:`_class_for`). Query contexts (where an error
arose: a SQL span or a DataFrame operation) cross the bridge as plain tuples and
are wrapped here as :class:`QueryContext` objects.
"""

from __future__ import annotations

import re
import warnings
from abc import ABC, abstractmethod
from collections.abc import Iterable
from enum import Enum
from typing import Any

# The message templates of the client-side errors this package raises: the wording of the
# same-named classes in PySpark 4.2.0's `pyspark/errors/error-conditions.json` (the client-side
# file; the JVM `error-conditions.json` vendored in krishiv-common carries none of these,
# not even the pre-existing ones like `NOT_EXPECTED_TYPE`).
_TEMPLATES = {
    # `pyspark.pipelines`.
    "DECORATOR_ARGUMENT_NOT_CALLABLE": (
        "The first positional argument passed to @<decorator_name> must be callable. Either add @<decorator_name> "
        "with no parameters to your function, or pass options to @<decorator_name> using keyword arguments "
        "(e.g. <example_usage>)."
    ),
    "CONFLICTING_PIPELINE_REFRESH_OPTIONS": (
        "--full-refresh-all option conflicts with <conflicting_option>\n"
        "The --full-refresh-all option performs a full refresh of all datasets, \n"
        "so specifying individual datasets with <conflicting_option> is not allowed."
    ),
    "GRAPH_ELEMENT_DEFINED_OUTSIDE_OF_DECLARATIVE_PIPELINE": (
        "APIs that define elements of a declarative pipeline can only be invoked within the context of defining a "
        "pipeline."
    ),
    "PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION": (
        "Pipeline definitions file `<file_path>` has an unsupported extension. Supported extensions are `.py` and "
        "`.sql`."
    ),
    "UNSUPPORTED_PIPELINES_DATASET_TYPE": "Unsupported pipelines dataset type: <dataset_type>.",
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.SET_RUNTIME_CONF": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead set configuration via the pipeline spec or use the 'spark_conf' argument in various decorators."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.SET_CURRENT_CATALOG": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead set catalog via the pipeline spec or the 'name' argument on the dataset decorators."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.SET_CURRENT_DATABASE": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead set database via the pipeline spec or the 'name' argument on the dataset decorators."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.DROP_TEMP_VIEW": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead remove the temporary view definition directly."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.DROP_GLOBAL_TEMP_VIEW": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead remove the temporary view definition directly."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.CREATE_TEMP_VIEW": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead use the @temporary_view decorator to define temporary views."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.CREATE_OR_REPLACE_TEMP_VIEW": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead use the @temporary_view decorator to define temporary views."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.CREATE_GLOBAL_TEMP_VIEW": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead use the @temporary_view decorator to define temporary views."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.CREATE_OR_REPLACE_GLOBAL_TEMP_VIEW": (
        "Session mutation <method> is not allowed in declarative pipelines. "
        "Instead use the @temporary_view decorator to define temporary views."
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.REGISTER_UDF": (
        "Session mutation <method> is not allowed in declarative pipelines. "
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.REGISTER_JAVA_UDF": (
        "Session mutation <method> is not allowed in declarative pipelines. "
    ),
    "SESSION_MUTATION_IN_DECLARATIVE_PIPELINE.REGISTER_JAVA_UDAF": (
        "Session mutation <method> is not allowed in declarative pipelines. "
    ),
    "_LEGACY_ERROR_TEMP_1312": "'<operation>' does not support bucketBy right now.",
    "_LEGACY_ERROR_TEMP_1313": "'<operation>' does not support bucketBy and sortBy right now.",
    "SORT_BY_WITHOUT_BUCKETING": "sortBy must be used together with bucketBy.",
    "CLASSIC_OPERATION_NOT_SUPPORTED_ON_DF": (
        "Calling property or member '<member>' is not supported in PySpark Classic, please use Spark Connect instead."
    ),
    "INVALID_MULTIPLE_ARGUMENT_CONDITIONS": "[<arg_names>] cannot be <condition>.",
    "ONLY_SUPPORTED_WITH_SPARK_CONNECT": (
        "<feature> is only supported with Spark Connect; however, the current Spark session does not use Spark Connect."
    ),
    # Raised here, before the engine sees a plan: the wording of Spark's `error-conditions.json`.
    "AMBIGUOUS_REFERENCE": "Reference <name> is ambiguous, could be: <referenceNames>.",
    "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE": (
        "Cannot resolve <sqlExpr> due to data type mismatch: The <paramIndex> parameter requires the "
        "<requiredType> type, however <inputSql> has the type <inputType>."
    ),
    "TRANSPOSE_EXCEED_ROW_LIMIT": (
        "Number of rows exceeds the allowed limit of <maxValues> for TRANSPOSE. If this was intended, set "
        "<config> to at least the current row count."
    ),
    "TRANSPOSE_INVALID_INDEX_COLUMN": "Invalid index column for TRANSPOSE because: <reason>",
    "TRANSPOSE_NO_LEAST_COMMON_TYPE": (
        "Transpose requires non-index columns to share a least common type, but <dt1> and <dt2> do not."
    ),
    "CANNOT_INFER_TYPE_FOR_FIELD": "Unable to infer the type of the field `<field_name>`.",
    "CANNOT_INFER_SCHEMA_FOR_TYPE": "Can not infer schema for type: `<data_type>`.",
    "FIELD_DATA_TYPE_UNACCEPTABLE": "<data_type> can not accept object <obj> in type <obj_type>.",
    "FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME": (
        "<field_name>: <data_type> can not accept object <obj> in type <obj_type>."
    ),
    "FIELD_NOT_NULLABLE": "Field is not nullable, but got None.",
    "FIELD_NOT_NULLABLE_WITH_NAME": "<field_name>: This field is not nullable, but got None.",
    "FIELD_STRUCT_LENGTH_MISMATCH": (
        "Length of object (<object_length>) does not match with length of fields (<field_length>)."
    ),
    "FIELD_STRUCT_LENGTH_MISMATCH_WITH_NAME": (
        "<field_name>: Length of object (<object_length>) does not match with length of fields (<field_length>)."
    ),
    "VALUE_NOT_PLAIN_COLUMN_REFERENCE": (
        "Value `<val>` in `<field_name>` should be a plain column reference such as `df.col` or `col('column')`."
    ),
    "VALUE_OUT_OF_BOUNDS": (
        "Value for `<arg_name>` must be between <lower_bound> and <upper_bound> (inclusive), got <actual>"
    ),
    "STRUCT_ARRAY_LENGTH_MISMATCH": (
        "Input row doesn't have expected number of values required by the schema. "
        "<expected> fields are required while <actual> values are provided."
    ),
    "NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION": (
        " The <roundedValue> rounded half up from <originalValue> cannot be represented as "
        "Decimal(<precision>, <scale>)."
    ),
    "UNSUPPORTED_TIME_TYPE": "The data type TIME is not supported.",
    "NOT_IMPLEMENTED": "<feature> is not implemented.",
    "CONTEXT_ONLY_VALID_ON_DRIVER": (
        "It appears that you are attempting to reference SparkContext from a broadcast variable, action, or "
        "transformation. SparkContext can only be used on the driver, not in code that runs on workers. For more "
        "information, see SPARK-5063."
    ),
    "CANNOT_SET_TOGETHER": "<arg_list> should not be set together.",
    "JVM_ATTRIBUTE_NOT_SUPPORTED": "Attribute `<attr_name>` is not supported: Krishiv runs without a JVM.",
    "CANNOT_BE_EMPTY": "At least one <item> must be specified.",
    "CANNOT_CONVERT_TYPE": "Cannot convert <from_type> into <to_type>.",
    "TOO_MANY_VALUES": "Expected <expected> values for `<item>`, got <actual>.",
    "NO_ACTIVE_OR_DEFAULT_SESSION": (
        "No active or default Spark session found. Please create a new Spark session before running the code."
    ),
    "ATTRIBUTE_NOT_SUPPORTED": "Attribute `<attr_name>` is not supported.",
    "ONLY_ALLOWED_FOR_SINGLE_COLUMN": "Argument `<arg_name>` can only be provided for a single column.",
    "NOT_EXPECTED_TYPE": "Argument `<arg_name>` should be <expected_type>, got <arg_type>.",
    "CANNOT_CONVERT_COLUMN_INTO_BOOL": (
        "Cannot convert column into bool: please use '&' for 'and', '|' for 'or', "
        "'~' for 'not' when building DataFrame boolean expressions."
    ),
    "DISALLOWED_TYPE_FOR_CONTAINER": (
        "Argument `<arg_name>`(type: <arg_type>) should only contain a type in [<allowed_types>], got <item_type>"
    ),
    "UNSUPPORTED_OPERATION": "<operation> is not supported.",
    "AXIS_LENGTH_MISMATCH": (
        "Length mismatch: Expected axis has <expected_length> elements, new values have <actual_length> elements."
    ),
    "CANNOT_INFER_EMPTY_SCHEMA": "Can not infer schema from an empty dataset.",
    "INVALID_NDARRAY_DIMENSION": "NumPy array input should be of <dimensions> dimensions.",
    "CANNOT_DETERMINE_TYPE": "Some of types cannot be determined after inferring.",
    "CANNOT_MERGE_TYPE": "Can not merge type `<data_type1>` and `<data_type2>`.",
    "INVALID_WHEN_USAGE": (
        "when() can only be applied on a Column previously generated by when() function, "
        "and cannot be applied once otherwise() is applied."
    ),
    "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE": (
        "The limit like expression <expr> is invalid. The <name> expression must be equal to or "
        "greater than 0, but got <v>."
    ),
    "NOT_NUMERIC_COLUMNS": (
        "Numeric aggregation function can only be applied on numeric columns, got <invalid_columns>."
    ),
    "NOT_LIST_OF_COLUMN": "Argument `<arg_name>` should be a list[Column], got <arg_type>.",
    "ONLY_ALLOW_SINGLE_TRIGGER": "Only a single trigger is allowed.",
    "ATTRIBUTE_NOT_CALLABLE": "Attribute `<attr_name>` in provided object `<obj_name>` is not callable.",
    "INVALID_STREAMING_SOURCE_NAME": (
        "Invalid streaming source name '<source_name>'. "
        "Source names must contain only ASCII letters, digits, and underscores."
    ),
    "REUSE_OBSERVATION": "An Observation can be used with a DataFrame only once.",
    "NO_OBSERVE_BEFORE_GET": "Should observe by calling `DataFrame.observe` before `get`.",
    "VALUE_ALLOWED": "Value for `<arg_name>` does not allow <disallowed_value>.",
    "VALUE_NOT_NON_EMPTY_STR": "Value for `<arg_name>` must be a non-empty string, got '<arg_value>'.",
    "VALUE_NOT_POSITIVE": "Value for `<arg_name>` must be positive, got '<arg_value>'.",
    "NEGATIVE_VALUE": "Value for `<arg_name>` must be greater than or equal to 0, got '<arg_value>'.",
    "ARGUMENT_REQUIRED": "Argument `<arg_name>` is required when <condition>.",
    "MIXED_TYPE_REPLACEMENT": "Mixed type replacements are not supported.",
    "LENGTH_SHOULD_BE_THE_SAME": (
        "<arg1> and <arg2> should be of the same length, got <arg1_length> and <arg2_length>."
    ),
    "VALUE_NOT_ALLOWED": "Value for `<arg_name>` has to be amongst the following values: <allowed_values>.",
    "VALUE_NOT_ANY_OR_ALL": "Value for `<arg_name>` must be 'any' or 'all', got '<arg_value>'.",
    "VALUE_NOT_PEARSON": "Value for `<arg_name>` only supports 'pearson', got '<arg_value>'.",
    "CANNOT_BE_NONE": "Argument `<arg_name>` cannot be None.",
    "WRONG_NUM_COLUMNS": "Function `<func_name>` should take at least <num_cols> columns.",
    "UNSUPPORTED_DATA_TYPE": "Unsupported DataType `<data_type>`.",
    "UNSUPPORTED_DATA_TYPE_FOR_ARROW": "Single data type <data_type> is not supported with Arrow.",
    "UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION": "<data_type> is not supported in conversion to Arrow.",
    "DIFFERENT_ROWS": "<error_msg>",
    "DIFFERENT_SCHEMA": "Schemas do not match.\n--- actual\n+++ expected\n<error_msg>",
    "DIFFERENT_PANDAS_DATAFRAME": (
        "DataFrames are not almost equal:\nLeft:\n<left>\n<left_dtype>\nRight:\n<right>\n<right_dtype>"
    ),
    "INVALID_TYPE": "Argument `<arg_name>` should not be a <arg_type>.",
    "INVALID_TYPE_DF_EQUALITY_ARG": ("Expected type <expected_type> for `<arg_name>` but got type <actual_type>."),
    # Python UDFs (P2-T059 unit 2c).
    "PACKAGE_NOT_INSTALLED": "<package_name> >= <minimum_version> must be installed; however, it was not found.",
    "UNSUPPORTED_PACKAGE_VERSION": (
        "<package_name> >= <minimum_version> must be installed; however, your version is <current_version>."
    ),
    "PLOT_INVALID_TYPE_COLUMN": ("Column <col_name> must be one of <valid_types> for plotting, got <col_type>."),
    "UNSUPPORTED_PIE_PLOT_PARAM": "Pie plot requires either a `y` column or `subplots=True`.",
    "UNSUPPORTED_PLOT_BACKEND": (
        "`<backend>` is not supported, it should be one of the values from <supported_backends>"
    ),
    "UNSUPPORTED_PLOT_BACKEND_PARAM": (
        "`<backend>` does not support `<param>` set to <value>, it should be one of the values from <supported_values>"
    ),
    "UNSUPPORTED_PLOT_KIND": (
        "`<plot_type>` is not supported, it should be one of the values from <supported_plot_types>"
    ),
    "ARROW_LEGACY_IPC_FORMAT": (
        "Arrow legacy IPC format is not supported in PySpark, please unset ARROW_PRE_0_15_IPC_FORMAT."
    ),
    "DUPLICATED_FIELD_NAME_IN_ARROW_STRUCT": (
        "Duplicated field names in Arrow Struct are not allowed, got <field_names>"
    ),
    "MALFORMED_VARIANT": "Variant binary is malformed. Please check the data source is valid.",
    # PySpark 4.2.0 raises this class without defining a message for it, so its own lookup fails there with
    # `ValueError: Cannot find main error class`. The wording is that of `VARIANT_CONSTRUCTOR_SIZE_LIMIT`.
    "VARIANT_SIZE_LIMIT_EXCEEDED": (
        "Cannot construct a Variant larger than 16 MiB. The maximum allowed size of a Variant value is 16 MiB."
    ),
    "UNKNOWN_VALUE_FOR": "Unknown value for `<var>`.",
    "TYPE_HINT_SHOULD_BE_SPECIFIED": "Type hints for <target> should be specified; however, got <sig>.",
    "UNSUPPORTED_SIGNATURE": "Unsupported signature: <signature>.",
    "RESULT_ROWS_MISMATCH": (
        "The number of output rows (<output_length>) must match the number of input rows (<input_length>)."
    ),
    "UDF_RETURN_TYPE": "Return type of the user-defined function should be <expected>, but is <actual>.",
    "SCHEMA_MISMATCH_FOR_PANDAS_UDF": (
        "Result vector from <udf_type> was not the required length: expected <expected>, got <actual>."
    ),
    "STOP_ITERATION_OCCURRED": "Caught StopIteration thrown from user's code; failing the task: <exc>",
    "CANNOT_SPECIFY_RETURN_TYPE_FOR_UDF": (
        "returnType can not be specified when `<arg_name>` is a user-defined function, but got <return_type>."
    ),
    "DATA_SOURCE_PUSHDOWN_DISABLED": (
        "<type> implements pushFilters() but filter pushdown is disabled because configuration '<conf>' is false. "
        "Set it to true to enable filter pushdown."
    ),
    "DATA_SOURCE_INVALID_RETURN_TYPE": (
        "Unsupported return type ('<type>') from Python data source '<name>'. Expected types: <supported_types>."
    ),
    "DATA_SOURCE_RETURN_SCHEMA_MISMATCH": (
        "Return schema mismatch in the result from 'read' method. Expected: <expected> columns, Found: <actual> "
        "columns. Make sure the returned values match the required output schema."
    ),
    "DATA_SOURCE_TYPE_MISMATCH": "Expected <expected>, but got <actual>.",
    "DATA_SOURCE_EXTRANEOUS_FILTERS": (
        "<type>.pushFilters() returned filters that are not part of the input. Make sure that each returned filter "
        "is one of the input filters by reference."
    ),
    # JVM classes the Python data source API raises itself (the engine's registry has them too).
    "PYTHON_DATA_SOURCE_ERROR": "Failed to <action> Python data source <type>: <msg>",
    "NO_ACTIVE_SESSION": "No active Spark session found. Please create a new Spark session before running the code.",
    "PYTHON_EXCEPTION": "<msg>: <traceback>",
    "COLUMN_IN_LIST": "`<func_name>` does not allow a Column in a list.",
    "KRISHIV_PYTHON_DATA_SOURCE_LIMIT": (
        "The Python data source <source> returned <bytes> bytes, over the <limit> byte limit of this embedded read "
        "path, which holds a source's rows in memory when a scan runs. Read less of it per query (narrow "
        "the source's options or split it into smaller sources)."
    ),
    "UNSUPPORTED_DATA_SOURCE_SAVE_MODE": (
        'The data source "<source>" cannot be written in the <createMode> mode. '
        'Please use either the "Append" or "Overwrite" mode instead.'
    ),
    "INVALID_UDF_EVAL_TYPE": "Eval type for UDF must be <eval_type>.",
    "INVALID_PANDAS_UDF_TYPE": "`<arg_name>` should be one of the values from PandasUDFType, got <arg_type>",
    "INVALID_PANDAS_UDF": "Invalid function: <detail>",
    "INVALID_RETURN_TYPE_FOR_PANDAS_UDF": "Pandas UDF should return StructType for <eval_type>, got <return_type>.",
    "INVALID_RETURN_TYPE_FOR_ARROW_UDF": (
        "Grouped and Cogrouped map Arrow UDF should return StructType for <eval_type>, got <return_type>."
    ),
    "CANNOT_PARSE_DATATYPE": "Unable to parse datatype. <msg>.",
    "HIGHER_ORDER_FUNCTION_SHOULD_RETURN_COLUMN": "Function `<func_name>` should return Column, got <return_type>.",
    "INPUT_NOT_FULLY_CONSUMED": "The input iterator must be fully consumed.",
    "INVALID_ARROW_UDTF_TABLE_ARGUMENT": (
        "Arrow UDTFs with PARTITION BY must have a TABLE argument that results in a PyArrow RecordBatch, but got "
        "<actual_type>."
    ),
    "INVALID_INTERVAL_CASTING": "Interval <start_field> to <end_field> is invalid.",
    "INVALID_TYPENAME_CALL": "StructField does not have typeName. Use typeName on its type explicitly instead.",
    "INVALID_WINDOW_BOUND_TYPE": "Invalid window bound type: <window_bound_type>.",
    "MALFORMED_GEOGRAPHY": "Geography binary is malformed. Please check the data source is valid.",
    "MALFORMED_GEOMETRY": "Geometry binary is malformed. Please check the data source is valid.",
    "NOT_SAME_TYPE": (
        "Argument `<arg_name1>` and `<arg_name2>` should be the same type, got <arg_type1> and <arg_type2>."
    ),
    "OUTPUT_EXCEEDS_INPUT_ROWS": "The number of output rows must not exceed the number of input rows.",
    "PYTHON_VERSION_MISMATCH": (
        "Python in worker has different version: <worker_version> than that in driver: <driver_version>, PySpark "
        "cannot run with different minor versions.\nPlease check environment variables PYSPARK_PYTHON and "
        "PYSPARK_DRIVER_PYTHON are correctly set."
    ),
    "RESULT_COLUMN_NAMES_MISMATCH": "Column names of the returned data do not match specified schema.<missing><extra>",
    "RESULT_COLUMN_SCHEMA_MISMATCH": (
        "Number of columns of the returned data doesn't match specified schema. Expected: <expected> Actual: <actual>"
    ),
    "RESULT_COLUMN_TYPES_MISMATCH": (
        "Column types of the returned data do not match specified schema. Mismatch: <mismatch>."
    ),
    "SLICE_WITH_STEP": "Slice with step is not supported.",
    "UDTF_ARROW_DATA_CONVERSION_ERROR": (
        "Cannot convert UDTF output to Arrow. Data: <data>. Schema: <schema>. Arrow Schema: <arrow_schema>."
    ),
    "UDTF_ARROW_TYPE_CONVERSION_ERROR": (
        "PyArrow UDTF must return an iterator of pyarrow.Table or pyarrow.RecordBatch objects."
    ),
    "UDTF_CONSTRUCTOR_INVALID_IMPLEMENTS_ANALYZE_METHOD": (
        "Failed to evaluate the user-defined table function '<name>' because its constructor is invalid: the "
        "function implements the 'analyze' method, but its constructor has more than two arguments (including the "
        "'self' reference). Please update the table function so that its constructor accepts exactly one 'self' "
        "argument, or one 'self' argument plus another argument for the result of the 'analyze' method, and try "
        "the query again."
    ),
    "UDTF_CONSTRUCTOR_INVALID_NO_ANALYZE_METHOD": (
        "Failed to evaluate the user-defined table function '<name>' because its constructor is invalid: the "
        "function does not implement the 'analyze' method, and its constructor has more than one argument "
        "(including the 'self' reference). Please update the table function so that its constructor accepts "
        "exactly one 'self' argument, and try the query again."
    ),
    "UDTF_EVAL_METHOD_ARGUMENTS_DO_NOT_MATCH_SIGNATURE": (
        "Failed to evaluate the user-defined table function '<name>' because the function arguments did not match "
        "the expected signature of the 'eval' method (<reason>). Please update the query so that this table "
        "function call provides arguments matching the expected signature, or else update the table function so "
        "that its 'eval' method accepts the provided arguments, and then try the query again."
    ),
    "UDTF_EXEC_ERROR": "User defined table function encountered an error in the '<method_name>' method: <error>",
    "UDTF_INVALID_OUTPUT_ROW_TYPE": (
        "The type of an individual output row in the '<func>' method of the UDTF is invalid. Each row should be a "
        "tuple, list, or dict, but got '<type>'. Please make sure that the output rows are of the correct type."
    ),
    "UDTF_RETURN_NOT_ITERABLE": (
        "The return value of the '<func>' method of the UDTF is invalid. It should be an iterable (e.g., generator "
        "or list), but got '<type>'. Please make sure that the UDTF returns one of these types."
    ),
    "UDTF_RETURN_SCHEMA_MISMATCH": (
        "The number of columns in the result does not match the specified schema. Expected column count: "
        "<expected>, Actual column count: <actual>. Please make sure the values returned by the '<func>' method "
        "have the same number of columns as specified in the output schema."
    ),
    "UNSUPPORTED_PARAM_TYPE_FOR_HIGHER_ORDER_FUNCTION": (
        "Function `<func_name>` should use only POSITIONAL or POSITIONAL OR KEYWORD arguments."
    ),
    "WRONG_NUM_ARGS_FOR_HIGHER_ORDER_FUNCTION": (
        "Function `<func_name>` should take between 1 and 3 arguments, but the provided function takes <num_args>."
    ),
}


class QueryContextType(Enum):
    """Where a :class:`QueryContext` came from (``pyspark.errors.QueryContextType``)."""

    SQL = 0
    DataFrame = 1


class QueryContext(ABC):
    """Where an error arose (``pyspark.errors.QueryContext``)."""

    @abstractmethod
    def contextType(self) -> QueryContextType:
        """Whether this context is a SQL span or a DataFrame operation."""
        ...

    @abstractmethod
    def objectType(self) -> str:
        """The object type of the query (``""`` when directly in the query)."""
        ...

    @abstractmethod
    def objectName(self) -> str:
        """The object name of the query (``""`` when directly in the query)."""
        ...

    @abstractmethod
    def startIndex(self) -> int:
        """The starting byte offset in the query text (0 for DataFrames)."""
        ...

    @abstractmethod
    def stopIndex(self) -> int:
        """The stopping byte offset, inclusive (0 for DataFrames)."""
        ...

    @abstractmethod
    def fragment(self) -> str:
        """The redacted query fragment (``""`` for DataFrames)."""
        ...

    @abstractmethod
    def callSite(self) -> str:
        """The user code that raised the error (``""``: not tracked yet)."""
        ...

    @abstractmethod
    def summary(self) -> str:
        """A short description of the error's cause."""
        ...


class SqlQueryContext(QueryContext):
    """A span of SQL text."""

    def __init__(
        self,
        fragment: str = "",
        start: int = 0,
        stop: int = 0,
        objectType: str = "",
        objectName: str = "",
        callSite: str = "",
        summary: str = "",
    ) -> None:
        self._fragment = fragment
        self._start = start
        self._stop = stop
        self._object_type = objectType
        self._object_name = objectName
        self._call_site = callSite
        self._summary = summary

    def contextType(self) -> QueryContextType:
        return QueryContextType.SQL

    def objectType(self) -> str:
        return self._object_type

    def objectName(self) -> str:
        return self._object_name

    def startIndex(self) -> int:
        return self._start

    def stopIndex(self) -> int:
        return self._stop

    def fragment(self) -> str:
        return self._fragment

    def callSite(self) -> str:
        return self._call_site

    def summary(self) -> str:
        return self._summary


class DataFrameQueryContext(QueryContext):
    """A DataFrame operation (call sites are not tracked yet)."""

    def __init__(self, callSite: str = "", summary: str = "") -> None:
        self._call_site = callSite
        self._summary = summary

    def contextType(self) -> QueryContextType:
        return QueryContextType.DataFrame

    def objectType(self) -> str:
        return ""

    def objectName(self) -> str:
        return ""

    def startIndex(self) -> int:
        return 0

    def stopIndex(self) -> int:
        return 0

    def fragment(self) -> str:
        return ""

    def callSite(self) -> str:
        return self._call_site

    def summary(self) -> str:
        return self._summary


def _context_from_native(raw: Any) -> QueryContext:
    """A :class:`QueryContext` for one bridge tuple
    ``(kind, fragment, start, stop, object_type, object_name, call_site, summary)``."""
    kind, fragment, start, stop, object_type, object_name, call_site, summary = raw
    if int(kind) == QueryContextType.DataFrame.value:
        return DataFrameQueryContext(callSite=str(call_site), summary=str(summary))
    return SqlQueryContext(
        fragment=str(fragment),
        start=int(start),
        stop=int(stop),
        objectType=str(object_type),
        objectName=str(object_name),
        callSite=str(call_site),
        summary=str(summary),
    )


# The SQLSTATE PySpark's error reader gives these classes (error-conditions.json), used when a raise
# site names none, so every raise of the class carries it.
_SQL_STATE_OF_CLASS: dict[str, str] = {
    "NOT_EXPECTED_TYPE": "42K09",
    "ATTRIBUTE_NOT_SUPPORTED": "0A000",
    "CLASSIC_OPERATION_NOT_SUPPORTED_ON_DF": "0A000",
    "ONLY_SUPPORTED_WITH_SPARK_CONNECT": "0A000",
}


class PySparkException(Exception):
    """Base of all Krishiv errors (``pyspark.errors.PySparkException``)."""

    def __init__(
        self,
        message: str | None = None,
        errorClass: str | None = None,
        messageParameters: dict[str, Any] | None = None,
        contexts: list[QueryContext] | list[tuple[Any, ...]] | None = None,
        sqlState: str | None = None,
        rendered: str | None = None,
    ) -> None:
        if message is None:
            if errorClass is None:
                raise ValueError("either message or errorClass must be given")
            message = _render(errorClass, messageParameters or {})
        super().__init__(message)
        self._message = message
        self._error_class = errorClass
        self._message_parameters = messageParameters
        self._contexts = [c if isinstance(c, QueryContext) else _context_from_native(c) for c in contexts or []]
        if sqlState is None and errorClass is not None:
            sqlState = _SQL_STATE_OF_CLASS.get(errorClass)
        self._sql_state = sqlState
        self._rendered = rendered

    def getCondition(self) -> str | None:
        """The error class (condition), e.g. ``TABLE_OR_VIEW_NOT_FOUND``."""
        return self._error_class

    def getErrorClass(self) -> str | None:
        """Deprecated name of :meth:`getCondition`."""
        warnings.warn("Deprecated in 4.0.0, use getCondition instead.", FutureWarning, stacklevel=2)
        return self._error_class

    def getSqlState(self) -> str | None:
        return self._sql_state

    def getMessage(self) -> str:
        return self._message

    def getMessageParameters(self) -> dict[str, Any] | None:
        return self._message_parameters

    def getQueryContext(self) -> list[QueryContext]:
        return list(self._contexts)

    def __str__(self) -> str:
        # As PySpark's classic exceptions: the message and, below it, the SQL span
        # that raised the error. ``getMessage()`` is the message alone.
        return self._message if self._rendered is None else self._rendered


#: The base class under Krishiv's own name.
KrishivException = PySparkException


class AnalysisException(PySparkException):
    """The query failed analysis (unresolved names, type mismatches, ...)."""


class ParseException(AnalysisException):
    """The SQL text did not parse."""


class ArithmeticException(PySparkException):
    """Arithmetic overflow or division by zero."""


class ArrayIndexOutOfBoundsException(PySparkException):
    pass


class DateTimeException(PySparkException):
    pass


class IllegalArgumentException(PySparkException):
    pass


class NumberFormatException(IllegalArgumentException):
    pass


class UnsupportedOperationException(PySparkException):
    pass


class SparkRuntimeException(PySparkException):
    pass


class PythonException(PySparkException):
    """A Python UDF, UDTF or data source task failed (``PYTHON_EXCEPTION``, SQLSTATE 38000).

    The message carries the Python traceback. As in PySpark, it is a ``PySparkException`` and not a
    ``SparkRuntimeException``."""


class SparkUpgradeException(PySparkException):
    pass


class SparkNoSuchElementException(PySparkException):
    pass


class QueryExecutionException(PySparkException):
    pass


class StreamingQueryException(PySparkException):
    """A streaming query that ended with an error, as ``pyspark.errors.StreamingQueryException``."""


class UnknownException(PySparkException):
    pass


class PySparkTypeError(PySparkException, TypeError):
    pass


class PySparkValueError(PySparkException, ValueError):
    pass


class PySparkAttributeError(PySparkException, AttributeError):
    pass


class PySparkRuntimeError(PySparkException, RuntimeError):
    pass


class _ClassicOnlyValueError(PySparkValueError, AttributeError):
    """A ``PySparkValueError`` of a property: also an ``AttributeError``, so ``hasattr`` and
    ``inspect.getmembers`` pass over the property."""


class _ConnectOnlyAttributeError(PySparkRuntimeError, AttributeError):
    """A ``PySparkRuntimeError`` of a property: also an ``AttributeError``, as above."""


class PySparkAssertionError(PySparkException, AssertionError):
    """An assertion in a test utility failed (``pyspark.errors.PySparkAssertionError``)."""

    def __init__(
        self,
        message: str | None = None,
        errorClass: str | None = None,
        messageParameters: dict[str, Any] | None = None,
        data: Iterable[Any] | None = None,
    ) -> None:
        super().__init__(message, errorClass, messageParameters)
        self.data = list(data) if data is not None else None


class PySparkNotImplementedError(PySparkException, NotImplementedError):
    pass


class PySparkNotImplementedAttributeError(PySparkNotImplementedError, AttributeError):
    """``NOT_IMPLEMENTED`` for an attribute: also an ``AttributeError``, so ``hasattr`` and
    ``getattr(obj, name, default)`` work on names the engine lacks (as PySpark Connect's JVM attributes)."""


class PySparkImportError(PySparkException, ImportError):
    pass


class PySparkIndexError(PySparkException, IndexError):
    pass


class PySparkKeyError(PySparkException, KeyError):
    pass


def _render(error_class: str, parameters: dict[str, Any]) -> str:
    template = _TEMPLATES.get(error_class, error_class)
    text = re.sub(r"<(\w+)>", lambda m: str(parameters.get(m.group(1), m.group(0))), template)
    return f"[{error_class}] {text}"


# Classes (by prefix) with their own Spark exception type, before the SQLSTATE rules.
_BY_PREFIX: tuple[tuple[str, type[PySparkException]], ...] = (
    # `spark-pipelines` raises the errors of a spec file itself, without a SQLSTATE.
    ("PIPELINE_SPEC_FIELD_NOT_DICT", PySparkTypeError),
    ("PIPELINE_SPEC_DICT_KEY_NOT_STRING", PySparkTypeError),
    ("PIPELINE_SPEC_DICT_VALUE_NOT_STRING", PySparkTypeError),
    ("PIPELINE_SPEC_", PySparkException),
    ("PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION", PySparkException),
    ("MULTIPLE_PIPELINE_SPEC_FILES_FOUND", PySparkException),
    # PySpark 4.2.0 raises a failed Python worker as `pyspark.errors.PythonException`.
    ("PYTHON_EXCEPTION", PythonException),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION", SparkUpgradeException),
    ("INVALID_ARRAY_INDEX", ArrayIndexOutOfBoundsException),
    # `QueryExecutionErrors.invalidRegexGroupIndexError`.
    ("INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX", SparkRuntimeException),
    ("INVALID_PARAMETER_VALUE", IllegalArgumentException),
    # `ConfigHelpers`: a rejected value of a registered config key (22022) is an
    # `SparkIllegalArgumentException`, which PySpark raises as `IllegalArgumentException`.
    ("INVALID_CONF_VALUE.", IllegalArgumentException),
    # Classes whose SQLSTATE does not say which exception Spark 4.3.0 raises.
    ("INVALID_INTERVAL_FORMAT", IllegalArgumentException),
    ("INVALID_TIMEZONE", DateTimeException),
    # Streaming (Spark 4.3.0 runs): a failed query, a bad output mode, a month interval, an action on a stream.
    ("STREAM_FAILED", StreamingQueryException),
    ("KRISHIV_STREAM_QUERY_NAME_ACTIVE", IllegalArgumentException),
    ("STREAMING_OUTPUT_MODE.INVALID", IllegalArgumentException),
    ("_LEGACY_ERROR_TEMP_3262", IllegalArgumentException),
    ("_LEGACY_ERROR_TEMP_3102", AnalysisException),
    ("STAR_GROUP_BY_POS", AnalysisException),
    ("UNSUPPORTED_TIME_TYPE", AnalysisException),
    ("WINDOW_FUNCTION_FRAME_NOT_ORDERED", AnalysisException),
    ("WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE", AnalysisException),
    # Spark's legacy analysis errors (`_LEGACY_ERROR_TEMP_1xxx`) are `AnalysisException`s.
    ("_LEGACY_ERROR_TEMP_1", AnalysisException),
    ("PARSE_", ParseException),
    # Both are 0A000. Spark raises the `@` syntax one from `QueryParsingErrors` and the other from
    # `QueryCompilationErrors`; the longer prefix comes first.
    ("UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX", ParseException),
    ("UNSUPPORTED_FEATURE.TIME_TRAVEL", AnalysisException),
    # From `QueryCompilationErrors` too, with `CHANGE_DATA_CAPTURE_ON_RELATION`.
    ("UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE", AnalysisException),
    # Spark raises it from `QueryCompilationErrors` for every `action`/`type` pair.
    ("PYTHON_DATA_SOURCE_ERROR", AnalysisException),
    # `CANNOT_MODIFY_CONFIG` and `CANNOT_MODIFY_STATIC_CONFIG` (46110) come from `QueryCompilationErrors`.
    ("CANNOT_MODIFY_", AnalysisException),
    ("UNSUPPORTED_DATATYPE", ParseException),
    ("INVALID_SQL_SYNTAX", ParseException),
    # Spark's unnamed errors: 0xxx come from `QueryParsingErrors`, 1xxx from `QueryCompilationErrors`.
    ("_LEGACY_ERROR_TEMP_0", ParseException),
    ("_LEGACY_ERROR_TEMP_1", AnalysisException),
)
# By SQLSTATE: the analyzer's class 42 (42601, syntax, is the parser's), arithmetic
# (22012 division by zero, 22003 overflow), datetime (22007, 22008), 0A000 unsupported.
_BY_SQL_STATE: dict[str, type[PySparkException]] = {
    "42601": ParseException,
    "22012": ArithmeticException,
    "22003": ArithmeticException,
    "22007": DateTimeException,
    "22008": DateTimeException,
    "22023": IllegalArgumentException,
    "0A000": UnsupportedOperationException,
}


def _cast_input_class(target: str) -> type[PySparkException]:
    """``CAST_INVALID_INPUT``'s exception, which Spark picks by the target type."""
    target = target.strip('"')
    if target == "BOOLEAN":
        return SparkRuntimeException
    if target.startswith(("DATE", "TIME")):
        return DateTimeException
    return NumberFormatException


def _class_for(
    error_class: str, sql_state: str | None, parameters: dict[str, str] | None = None
) -> type[PySparkException]:
    if error_class == "CAST_INVALID_INPUT":
        return _cast_input_class((parameters or {}).get("targetType", ""))
    for prefix, cls in _BY_PREFIX:
        if error_class.startswith(prefix):
            return cls
    if sql_state in _BY_SQL_STATE:
        return _BY_SQL_STATE[sql_state]
    if sql_state is not None and sql_state.startswith("42"):
        return AnalysisException
    return SparkRuntimeException


#: Krishiv classes standing for a Java ``IllegalArgumentException`` Spark raises without
#: an error class (``reason`` is Java's message).
_JAVA_CLASSLESS = frozenset({"KRISHIV_INVALID_FORMAT_STRING", "KRISHIV_INVALID_BASE64_INPUT"})


def _from_native(
    error_class: str,
    sql_state: str | None,
    message: str,
    parameters: dict[str, str],
    contexts: list[tuple[Any, ...]] | None = None,
    rendered: str | None = None,
) -> PySparkException:
    """The exception for an engine error (called by ``krishiv._native``); ``rendered`` is
    the message followed by the SQL span that raised the error, when the query text is known."""
    if error_class in _JAVA_CLASSLESS:
        # Spark raises a Java exception without an error class here; PySpark 4.2.0's
        # Connect client raises it from the ``classes`` chain with the Java message
        # alone and no condition, SQLSTATE or parameters.
        return IllegalArgumentException(parameters.get("reason", message), messageParameters={})
    return _class_for(error_class, sql_state, parameters)(
        message,
        errorClass=error_class,
        messageParameters=parameters,
        contexts=contexts,
        sqlState=sql_state,
        rendered=rendered,
    )


def not_expected_type(arg_name: str, expected: str, value: object) -> PySparkTypeError:
    return PySparkTypeError(
        errorClass="NOT_EXPECTED_TYPE",
        messageParameters={"arg_name": arg_name, "expected_type": expected, "arg_type": type(value).__name__},
    )


def not_implemented(feature: str) -> PySparkNotImplementedError:
    return PySparkNotImplementedError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": feature})


class UnsupportedFeatureAttributeError(UnsupportedOperationException, AttributeError):
    """``KRISHIV_UNSUPPORTED_FEATURE`` raised where Spark has an attribute Krishiv lacks. It is also an
    ``AttributeError``, so ``getattr(obj, name, default)``, ``hasattr`` and ``inspect.getmembers`` treat the
    name as absent, as they do for a plain missing attribute."""


class UnsupportedFeatureImportError(UnsupportedOperationException, ImportError):
    """``KRISHIV_UNSUPPORTED_FEATURE`` raised by importing a module Krishiv lacks. It is also an
    ``ImportError``, so ``try: import x except ImportError`` and ``pkgutil.walk_packages`` treat the
    module as absent."""


def _unsupported_args(feature: str) -> dict[str, Any]:
    return {
        "errorClass": "KRISHIV_UNSUPPORTED_FEATURE",
        "messageParameters": {"feature": feature},
        "sqlState": "0A000",
    }


def _unsupported_text(feature: str) -> str:
    return f"[KRISHIV_UNSUPPORTED_FEATURE] The feature {feature} is not supported by Krishiv yet. SQLSTATE: 0A000"


def unsupported_attribute(feature: str) -> UnsupportedFeatureAttributeError:
    """:func:`unsupported_feature` for an attribute or property (also an ``AttributeError``)."""
    return UnsupportedFeatureAttributeError(_unsupported_text(feature), **_unsupported_args(feature))


def only_with_connect(feature: str) -> PySparkRuntimeError:
    """Spark's error of a classic session for a member only its Spark Connect sessions have."""
    return PySparkRuntimeError(errorClass="ONLY_SUPPORTED_WITH_SPARK_CONNECT", messageParameters={"feature": feature})


def connect_only_attribute(feature: str) -> PySparkRuntimeError:
    """:func:`only_with_connect` for a property: ``hasattr`` is ``False``."""
    return _ConnectOnlyAttributeError(
        errorClass="ONLY_SUPPORTED_WITH_SPARK_CONNECT", messageParameters={"feature": feature}
    )


def classic_only_attribute(member: str) -> PySparkValueError:
    """Spark's error of a classic DataFrame for a property only Spark Connect frames have."""
    return _ClassicOnlyValueError(
        errorClass="CLASSIC_OPERATION_NOT_SUPPORTED_ON_DF", messageParameters={"member": member}
    )


def unsupported_module(feature: str) -> UnsupportedFeatureImportError:
    """:func:`unsupported_feature` for a module (also an ``ImportError``)."""
    return UnsupportedFeatureImportError(_unsupported_text(feature), **_unsupported_args(feature))


def not_implemented_attribute(feature: str) -> PySparkNotImplementedAttributeError:
    """:func:`not_implemented` for a property: ``hasattr`` is ``False`` and the error still says ``NOT_IMPLEMENTED``."""
    return PySparkNotImplementedAttributeError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": feature})


def unsupported_feature(feature: str) -> UnsupportedOperationException:
    """The engine's unsupported-feature error, as the engine itself raises it
    (``KRISHIV_UNSUPPORTED_FEATURE``, SQLSTATE ``0A000``): for a PySpark method
    whose plan the engine cannot build or run yet, where emulating it is out
    of scope. Raised eagerly, as there is no plan to attach it to."""
    return UnsupportedOperationException(_unsupported_text(feature), **_unsupported_args(feature))
