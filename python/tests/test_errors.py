# SPDX-License-Identifier: Apache-2.0
"""``krishiv.errors``: the hierarchy of ``pyspark.errors`` (Spark 4.2) and the mapping from engine errors."""

from __future__ import annotations

import pytest

from krishiv import errors


def test_hierarchy_matches_pyspark_4_2() -> None:
    assert issubclass(errors.ParseException, errors.AnalysisException)
    assert issubclass(errors.NumberFormatException, errors.IllegalArgumentException)
    assert issubclass(errors.PySparkTypeError, TypeError)
    assert issubclass(errors.PySparkValueError, ValueError)
    assert issubclass(errors.PySparkAttributeError, AttributeError)
    assert issubclass(errors.PySparkNotImplementedError, NotImplementedError)
    assert issubclass(errors.PySparkRuntimeError, RuntimeError)
    assert issubclass(errors.PySparkImportError, ImportError)
    assert issubclass(errors.PySparkAssertionError, AssertionError)
    assert issubclass(errors.PySparkIndexError, IndexError)
    assert issubclass(errors.PySparkKeyError, KeyError)
    for cls in (
        errors.AnalysisException,
        errors.ArithmeticException,
        errors.ArrayIndexOutOfBoundsException,
        errors.DateTimeException,
        errors.IllegalArgumentException,
        errors.UnsupportedOperationException,
        errors.SparkRuntimeException,
        errors.PythonException,
        errors.SparkUpgradeException,
        errors.SparkNoSuchElementException,
        errors.QueryExecutionException,
        errors.UnknownException,
    ):
        assert issubclass(cls, errors.PySparkException)
    assert errors.KrishivException is errors.PySparkException


@pytest.mark.parametrize(
    ("error_class", "sql_state", "expected"),
    [
        ("TABLE_OR_VIEW_NOT_FOUND", "42P01", errors.AnalysisException),
        ("UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703", errors.AnalysisException),
        ("PARSE_SYNTAX_ERROR", "42601", errors.ParseException),
        ("_LEGACY_ERROR_TEMP_0035", None, errors.ParseException),
        ("_LEGACY_ERROR_TEMP_1035", None, errors.AnalysisException),
        ("_LEGACY_ERROR_TEMP_2000", None, errors.SparkRuntimeException),
        ("INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE", "42000", errors.ParseException),
        ("UNSUPPORTED_DATATYPE", "0A000", errors.ParseException),
        ("SOME_SYNTAX", "42601", errors.ParseException),
        ("DIVIDE_BY_ZERO", "22012", errors.ArithmeticException),
        ("ARITHMETIC_OVERFLOW", "22003", errors.ArithmeticException),
        ("CAST_INVALID_INPUT", "22018", errors.NumberFormatException),
        ("INVALID_ARRAY_INDEX", "22003", errors.ArrayIndexOutOfBoundsException),
        ("INVALID_PARAMETER_VALUE.X", "22023", errors.IllegalArgumentException),
        ("SOME_BAD_VALUE", "22023", errors.IllegalArgumentException),
        ("CANNOT_PARSE_TIMESTAMP", "22007", errors.DateTimeException),
        ("INCONSISTENT_BEHAVIOR_CROSS_VERSION.X", "42K0B", errors.SparkUpgradeException),
        ("KRISHIV_UNSUPPORTED_FEATURE", "0A000", errors.UnsupportedOperationException),
        ("KRISHIV_INVALID_ARROW_DATA", "22000", errors.SparkRuntimeException),
        ("INTERNAL_ERROR", None, errors.SparkRuntimeException),
        ("PYTHON_EXCEPTION", "38000", errors.PythonException),
    ],
)
def test_native_errors_map_by_class_and_sqlstate(error_class: str, sql_state: str | None, expected: type) -> None:
    e = errors._from_native(error_class, sql_state, f"[{error_class}] m", {"p": "v"})
    assert type(e) is expected
    assert e.getCondition() == error_class
    with pytest.warns(FutureWarning, match="getCondition"):
        assert e.getErrorClass() == error_class
    assert e.getSqlState() == sql_state
    assert e.getMessage() == str(e) == f"[{error_class}] m"
    assert e.getMessageParameters() == {"p": "v"}
    assert e.getQueryContext() == []


@pytest.mark.parametrize(
    ("error_class", "sql_state", "parameters", "expected"),
    [
        ("CAST_INVALID_INPUT", "22018", {"targetType": '"INT"'}, errors.NumberFormatException),
        ("CAST_INVALID_INPUT", "22018", {"targetType": '"DECIMAL(10,2)"'}, errors.NumberFormatException),
        ("CAST_INVALID_INPUT", "22018", {"targetType": '"BOOLEAN"'}, errors.SparkRuntimeException),
        ("CAST_INVALID_INPUT", "22018", {"targetType": '"DATE"'}, errors.DateTimeException),
        ("CAST_INVALID_INPUT", "22018", {"targetType": '"TIMESTAMP_NTZ"'}, errors.DateTimeException),
        ("CAST_INVALID_INPUT", "22018", {"targetType": '"TIME(6)"'}, errors.DateTimeException),
        ("INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX", "22023", {}, errors.SparkRuntimeException),
        ("INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING", "22006", {}, errors.IllegalArgumentException),
        ("INVALID_TIMEZONE", "22009", {}, errors.DateTimeException),
        ("INVALID_CONF_VALUE.TYPE_MISMATCH", "22022", {}, errors.IllegalArgumentException),
        ("INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS", "22022", {}, errors.IllegalArgumentException),
        ("INVALID_CONF_VALUE.REQUIREMENT", "22022", {}, errors.IllegalArgumentException),
        ("STAR_GROUP_BY_POS", "0A000", {}, errors.AnalysisException),
        ("UNSUPPORTED_TIME_TYPE", "0A000", {}, errors.AnalysisException),
        ("UNSUPPORTED_FEATURE.TIME_TRAVEL", "0A000", {}, errors.AnalysisException),
        ("UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX", "0A000", {}, errors.ParseException),
        ("WINDOW_FUNCTION_FRAME_NOT_ORDERED", "42601", {}, errors.AnalysisException),
        ("WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE", "42601", {}, errors.AnalysisException),
    ],
)
def test_native_errors_with_their_own_spark_exception(
    error_class: str, sql_state: str, parameters: dict[str, str], expected: type
) -> None:
    e = errors._from_native(error_class, sql_state, f"[{error_class}] m", parameters)
    assert type(e) is expected


def test_rendered_text_is_only_the_str() -> None:
    rendered = "[X] m\n== SQL (line 1, position 1) ==\nx\n^"
    e = errors._from_native("X", "42703", "[X] m", {}, None, rendered)
    assert str(e) == rendered
    assert e.getMessage() == "[X] m"
    assert e.args == ("[X] m",)
    assert str(errors._from_native("X", "42703", "[X] m", {})) == "[X] m"


def test_client_errors_render_templates() -> None:
    e = errors.not_expected_type("col", "Column", 1)
    assert str(e) == "[NOT_EXPECTED_TYPE] Argument `col` should be Column, got int."
    assert e.getCondition() == "NOT_EXPECTED_TYPE"
    assert str(errors.not_implemented("x")) == "[NOT_IMPLEMENTED] x is not implemented."
    assert str(errors.PySparkValueError(errorClass="UNKNOWN_CLASS")) == "[UNKNOWN_CLASS] UNKNOWN_CLASS"
    with pytest.raises(ValueError, match="message or errorClass"):
        errors.PySparkException()


@pytest.mark.parametrize(
    ("error_class", "reason"),
    [
        ("KRISHIV_INVALID_FORMAT_STRING", "Flags = '+ '"),
        ("KRISHIV_INVALID_BASE64_INPUT", "Last unit does not have enough valid bits"),
    ],
)
def test_java_exceptions_spark_raises_without_a_class(error_class: str, reason: str) -> None:
    # PySpark 4.2.0's Connect client: the class from the Java ``classes`` chain, the Java
    # message alone, no condition or SQLSTATE.
    e = errors._from_native(error_class, "22023", f"[{error_class}] m", {"reason": reason, "exception": "x"})
    assert type(e) is errors.IllegalArgumentException
    assert str(e) == reason
    assert e.getMessage() == reason
    assert e.getCondition() is None
    assert e.getSqlState() is None
    assert e.getMessageParameters() == {}
