# SPDX-License-Identifier: Apache-2.0
"""``spark.tvf``: the table-valued functions as methods, as ``pyspark.sql.tvf.TableValuedFunction``."""

from __future__ import annotations

from typing import TYPE_CHECKING

from krishiv.errors import PySparkValueError
from krishiv.sql.column import _operand
from krishiv.sql.dataframe import DataFrame

if TYPE_CHECKING:
    from krishiv.sql.column import Column
    from krishiv.sql.session import SparkSession

__all__ = ["TableValuedFunction"]


class TableValuedFunction:
    """The table-valued functions of a session (``spark.tvf``); each method returns a :class:`DataFrame`.

    The arguments are columns that read no table: literals and expressions of them, or, on the
    right of ``lateralJoin``, columns of the left side marked with ``Column.outer()``.

    Examples
    --------
    >>> import krishiv.sql.functions as sf
    >>> spark.tvf.explode(sf.array(sf.lit(1), sf.lit(2))).show()
    +---+
    |col|
    +---+
    |  1|
    |  2|
    +---+
    """

    def __init__(self, sparkSession: SparkSession) -> None:
        self._sparkSession = sparkSession

    def _call(self, name: str, *args: Column) -> DataFrame:
        native = self._sparkSession._native.table_function(name, [_operand(a) for a in args])
        return DataFrame(native, self._sparkSession)

    def range(self, start: int, end: int | None = None, step: int = 1, numPartitions: int | None = None) -> DataFrame:
        """As :meth:`SparkSession.range`."""
        return self._sparkSession.range(start, end, step, numPartitions)

    def explode(self, collection: Column) -> DataFrame:
        """One row per element of the array (or entry of the map) ``collection``."""
        return self._call("explode", collection)

    def explode_outer(self, collection: Column) -> DataFrame:
        """As :meth:`explode`, and a null or empty ``collection`` gives one row of nulls."""
        return self._call("explode_outer", collection)

    def inline(self, input: Column) -> DataFrame:
        """One row per struct of the array of structs ``input``, one column per field."""
        return self._call("inline", input)

    def inline_outer(self, input: Column) -> DataFrame:
        """As :meth:`inline`, and a null or empty ``input`` gives one row of nulls."""
        return self._call("inline_outer", input)

    def json_tuple(self, input: Column, *fields: Column) -> DataFrame:
        """One row with the top-level ``fields`` of the JSON string ``input`` as the strings ``c0``, ``c1``, ..."""
        if len(fields) == 0:
            raise PySparkValueError(errorClass="CANNOT_BE_EMPTY", messageParameters={"item": "field"})
        return self._call("json_tuple", input, *fields)

    def posexplode(self, collection: Column) -> DataFrame:
        """As :meth:`explode`, with the position of the element first (``pos``)."""
        return self._call("posexplode", collection)

    def posexplode_outer(self, collection: Column) -> DataFrame:
        """As :meth:`posexplode`, and a null or empty ``collection`` gives one row of nulls."""
        return self._call("posexplode_outer", collection)

    def stack(self, n: Column, *fields: Column) -> DataFrame:
        """Separates ``fields`` into ``n`` rows (a literal column), padding the last one with nulls."""
        return self._call("stack", n, *fields)

    def collations(self) -> DataFrame:
        """The collations the engine knows."""
        return self._call("collations")

    def sql_keywords(self) -> DataFrame:
        """The SQL keywords (``keyword``) and whether each is ``reserved``."""
        return self._call("sql_keywords")

    def variant_explode(self, input: Column) -> DataFrame:
        """One row (``pos``, ``key``, ``value``) per field of the variant object, or element of the variant array."""
        return self._call("variant_explode", input)

    def variant_explode_outer(self, input: Column) -> DataFrame:
        """As :meth:`variant_explode`, and a null or empty ``input`` gives one row of nulls."""
        return self._call("variant_explode_outer", input)

    def python_worker_logs(self) -> DataFrame:
        """The logs of Python workers."""
        return self._call("python_worker_logs")
