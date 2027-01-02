# SPDX-License-Identifier: Apache-2.0
"""``DataFrameReader`` (``spark.read``), ``DataFrameWriter`` (``df.write``)
and ``DataFrameWriterV2`` (``df.writeTo``).

The format and path are checked when the query is analyzed; save modes are
checked by the engine (``SaveMode::parse``), so the writer passes the mode
string through unchanged.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from krishiv.errors import (
    AnalysisException,
    PySparkTypeError,
    PySparkValueError,
    not_expected_type,
    unsupported_feature,
)
from krishiv.sql.column import Column
from krishiv.sql.dataframe import DataFrame
from krishiv.sql.types import StructType

if TYPE_CHECKING:
    from krishiv.sql.session import SparkSession


def _refuse_jdbc(source: str) -> None:
    """``format('jdbc')`` fails where it is named, not later as a wrong-typed ``path``."""
    if isinstance(source, str) and source.lower() == "jdbc":
        raise unsupported_feature("the jdbc data source (there is no JDBC data source)")


def _schema_type_error(schema: object) -> PySparkTypeError:
    """`NOT_EXPECTED_TYPE` for a reader schema that is neither a :class:`StructType` nor a DDL string."""
    return PySparkTypeError(
        errorClass="NOT_EXPECTED_TYPE",
        messageParameters={
            "arg_name": "schema",
            "expected_type": "str or struct type",
            "arg_type": type(schema).__name__,
        },
    )


class DataFrameReader:
    """Reads files and tables into DataFrames.

    ``spark.read.format(...).option(...).load(path)``, or the ``csv``, ``json`` and ``parquet`` shorthands.
    """

    def __init__(self, session: SparkSession) -> None:
        self._session = session
        self._format = "parquet"
        self._options: list[tuple[str, str]] = []
        # The options that name a secret, as (option, scope, key); no name is also in `_options`.
        self._secrets: list[tuple[str, str, str]] = []
        # The user's schema as (JSON of a StructType, DDL string): one of them, or neither.
        self._schema: tuple[str | None, str | None] = (None, None)

    def format(self, source: str) -> DataFrameReader:
        """Sets the data source format (``parquet``, ``csv``, ``json`` ...)."""
        _refuse_jdbc(source)
        self._format = source
        return self

    def schema(self, schema: StructType | str) -> DataFrameReader:
        """The input schema: a :class:`StructType` or a DDL string (``"a INT,
        b STRING"``). The files are read as its columns, never inferred; as in
        Spark, partition columns found under the path come last (one the schema
        names takes its type) and every column reads as nullable."""
        if isinstance(schema, StructType):
            self._schema = (schema.json(), None)
        elif isinstance(schema, str):
            self._schema = (None, schema)
        else:
            raise _schema_type_error(schema)
        return self

    def option(self, key: str, value: object) -> DataFrameReader:
        """Adds one reader option."""
        text = _option_text(value)
        self._secrets = [s for s in self._secrets if s[0].lower() != key.lower()]
        self._options.append((key, text))
        return self

    def option_secret(self, option: str, scope: str, key: str) -> DataFrameReader:
        """Sets ``option`` to the secret ``key`` of the secret scope ``scope``, by name: the engine reads the
        value when it opens the source, and no plan or message shows it.

        A Krishiv extension, not an Apache Spark API. Only a connector registered with the engine follows the
        reference, and a connector is registered from Rust: a file format, a table and a Python data source
        refuse it (``KRISHIV_UNSUPPORTED_FEATURE``).
        """
        for name, value in (("option", option), ("scope", scope), ("key", key)):
            if not isinstance(value, str):
                raise not_expected_type(name, "str", value)
        self._options = [o for o in self._options if o[0].lower() != option.lower()]
        self._secrets = [s for s in self._secrets if s[0].lower() != option.lower()]
        self._secrets.append((option, scope, key))
        return self

    def options(self, **options: object) -> DataFrameReader:
        """Adds several reader options."""
        for key, value in options.items():
            self.option(key, value)
        return self

    def load(self, path: str | list[str] | None = None, format: str | None = None, **options: object) -> DataFrame:
        """Reads ``path`` in the configured format."""
        if format is not None:
            self.format(format)
        schema = options.pop("schema", None)
        if isinstance(schema, (StructType, str)):
            self.schema(schema)
        elif schema is not None:
            raise _schema_type_error(schema)
        self.options(**options)
        from krishiv.sql import datasource
        from krishiv.sql.datasource import CaseInsensitiveDict

        entry = datasource.registered(self._session, self._format) if isinstance(self._format, str) else None
        if entry is not None:
            if self._secrets:
                raise unsupported_feature(
                    f"a secret reference in the option `{self._secrets[0][0]}` of a Python data source"
                )
            opts = CaseInsensitiveDict(self._options)
            if path is not None:
                if isinstance(path, list) and len(path) != 1:
                    raise not_expected_type("path", "str", path)
                opts["path"] = path if isinstance(path, str) else path[0]
            user_schema: StructType | str | None = self._schema[0] or self._schema[1]
            if self._schema[0] is not None:
                user_schema = StructType.fromJson(json.loads(self._schema[0]))
            return datasource.load(self._session, entry, opts, user_schema)
        if path is None:
            raise not_expected_type("path", "str or list of str", path)
        paths = [path] if isinstance(path, str) else list(path)
        schema_json, schema_ddl = self._schema
        native = self._session._native.read(self._format, paths, self._options, schema_json, schema_ddl, self._secrets)
        native.schema()  # as Spark resolves the relation at the read: a missing path raises here (PY-080)
        return DataFrame(native, self._session)

    def parquet(self, *paths: str, **options: object) -> DataFrame:
        """Reads Parquet file(s) at ``paths``. As PySpark's: only the options below are read from
        ``options``, and one given as ``None`` is not set."""
        names = (
            "mergeSchema",
            "pathGlobFilter",
            "recursiveFileLookup",
            "modifiedBefore",
            "modifiedAfter",
            "datetimeRebaseMode",
            "int96RebaseMode",
        )
        given = {k: options[k] for k in names if options.get(k) is not None}
        return self.load(list(paths), format="parquet", **given)

    def csv(
        self,
        path: str | list[str],
        schema: StructType | str | None = None,
        sep: object = None,
        encoding: object = None,
        quote: object = None,
        escape: object = None,
        comment: object = None,
        header: object = None,
        inferSchema: object = None,
        ignoreLeadingWhiteSpace: object = None,
        ignoreTrailingWhiteSpace: object = None,
        nullValue: object = None,
        nanValue: object = None,
        positiveInf: object = None,
        negativeInf: object = None,
        dateFormat: object = None,
        timestampFormat: object = None,
        maxColumns: object = None,
        maxCharsPerColumn: object = None,
        maxMalformedLogPerPartition: object = None,
        mode: object = None,
        columnNameOfCorruptRecord: object = None,
        multiLine: object = None,
        charToEscapeQuoteEscaping: object = None,
        samplingRatio: object = None,
        enforceSchema: object = None,
        emptyValue: object = None,
        locale: object = None,
        lineSep: object = None,
        pathGlobFilter: object = None,
        recursiveFileLookup: object = None,
        modifiedBefore: object = None,
        modifiedAfter: object = None,
        unescapedQuoteHandling: object = None,
        **options: object,
    ) -> DataFrame:
        """Reads CSV file(s) at ``path``. PySpark's parameters, in its order; one given as ``None`` is not set."""
        given = {
            "schema": schema,
            "sep": sep,
            "encoding": encoding,
            "quote": quote,
            "escape": escape,
            "comment": comment,
            "header": header,
            "inferSchema": inferSchema,
            "ignoreLeadingWhiteSpace": ignoreLeadingWhiteSpace,
            "ignoreTrailingWhiteSpace": ignoreTrailingWhiteSpace,
            "nullValue": nullValue,
            "nanValue": nanValue,
            "positiveInf": positiveInf,
            "negativeInf": negativeInf,
            "dateFormat": dateFormat,
            "timestampFormat": timestampFormat,
            "maxColumns": maxColumns,
            "maxCharsPerColumn": maxCharsPerColumn,
            "maxMalformedLogPerPartition": maxMalformedLogPerPartition,
            "mode": mode,
            "columnNameOfCorruptRecord": columnNameOfCorruptRecord,
            "multiLine": multiLine,
            "charToEscapeQuoteEscaping": charToEscapeQuoteEscaping,
            "samplingRatio": samplingRatio,
            "enforceSchema": enforceSchema,
            "emptyValue": emptyValue,
            "locale": locale,
            "lineSep": lineSep,
            "pathGlobFilter": pathGlobFilter,
            "recursiveFileLookup": recursiveFileLookup,
            "modifiedBefore": modifiedBefore,
            "modifiedAfter": modifiedAfter,
            "unescapedQuoteHandling": unescapedQuoteHandling,
        }
        options.update(given)
        set_options = {k: v for k, v in options.items() if v is not None}
        return self.load(path, format="csv", **set_options)

    def json(
        self,
        path: str | list[str],
        schema: StructType | str | None = None,
        primitivesAsString: object = None,
        prefersDecimal: object = None,
        allowComments: object = None,
        allowUnquotedFieldNames: object = None,
        allowSingleQuotes: object = None,
        allowNumericLeadingZero: object = None,
        allowBackslashEscapingAnyCharacter: object = None,
        mode: object = None,
        columnNameOfCorruptRecord: object = None,
        dateFormat: object = None,
        timestampFormat: object = None,
        multiLine: object = None,
        allowUnquotedControlChars: object = None,
        lineSep: object = None,
        samplingRatio: object = None,
        dropFieldIfAllNull: object = None,
        encoding: object = None,
        locale: object = None,
        pathGlobFilter: object = None,
        recursiveFileLookup: object = None,
        modifiedBefore: object = None,
        modifiedAfter: object = None,
        allowNonNumericNumbers: object = None,
        useUnsafeRow: object = None,
        **options: object,
    ) -> DataFrame:
        """Reads JSON-lines file(s) at ``path``. PySpark's parameters in its order; ``None`` means not set."""
        given = {
            "schema": schema,
            "primitivesAsString": primitivesAsString,
            "prefersDecimal": prefersDecimal,
            "allowComments": allowComments,
            "allowUnquotedFieldNames": allowUnquotedFieldNames,
            "allowSingleQuotes": allowSingleQuotes,
            "allowNumericLeadingZero": allowNumericLeadingZero,
            "allowBackslashEscapingAnyCharacter": allowBackslashEscapingAnyCharacter,
            "mode": mode,
            "columnNameOfCorruptRecord": columnNameOfCorruptRecord,
            "dateFormat": dateFormat,
            "timestampFormat": timestampFormat,
            "multiLine": multiLine,
            "allowUnquotedControlChars": allowUnquotedControlChars,
            "lineSep": lineSep,
            "samplingRatio": samplingRatio,
            "dropFieldIfAllNull": dropFieldIfAllNull,
            "encoding": encoding,
            "locale": locale,
            "pathGlobFilter": pathGlobFilter,
            "recursiveFileLookup": recursiveFileLookup,
            "modifiedBefore": modifiedBefore,
            "modifiedAfter": modifiedAfter,
            "allowNonNumericNumbers": allowNonNumericNumbers,
            "useUnsafeRow": useUnsafeRow,
        }
        options.update(given)
        set_options = {k: v for k, v in options.items() if v is not None}
        return self.load(path, format="json", **set_options)

    def excel(self, path: str | list[str], **options: object) -> DataFrame:
        """Reads the Excel workbook(s) (``.xlsx``, ``.xlsm``, ``.xls``) at ``path``: ``format("excel")``.

        A Krishiv extension, not an Apache Spark API. It accepts the option names of ``spark.read.excel`` in
        Databricks Runtime 17.1 (``dataAddress``, ``headerRows``, ``operation``, ``ignoreMissingSheet``,
        ``dateFormat``, ``timestampNTZFormat``); ``headerRows`` above 1 and ``sheetIndex`` are Krishiv's own.
        Macros are never run. Databricks is a trademark of Databricks, Inc.; Krishiv is not affiliated with or
        endorsed by it.
        """
        return self.load(path, format="excel", **options)

    def text(
        self,
        paths: str | list[str],
        wholetext: bool = False,
        lineSep: str | None = None,
        pathGlobFilter: str | None = None,
        recursiveFileLookup: bool | None = None,
        modifiedBefore: str | None = None,
        modifiedAfter: str | None = None,
    ) -> DataFrame:
        """Reads text files into a DataFrame with one string column ``value`` per line (the whole
        file per row with ``wholetext``)."""
        options: dict[str, object] = {
            "wholetext": wholetext,
            "lineSep": lineSep,
            "pathGlobFilter": pathGlobFilter,
            "recursiveFileLookup": recursiveFileLookup,
            "modifiedBefore": modifiedBefore,
            "modifiedAfter": modifiedAfter,
        }
        # As PySpark's shortcuts: an option given as ``None`` is not set; ``wholetext=False`` is forwarded so it
        # resets an earlier ``True`` on a reused reader.
        given = {k: v for k, v in options.items() if v is not None}
        return self.load(paths, format="text", **given)

    def table(self, tableName: str) -> DataFrame:
        """The table or view ``tableName`` as a DataFrame (as ``spark.table``)."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        if self._schema != (None, None):
            raise AnalysisException(errorClass="_LEGACY_ERROR_TEMP_1189", messageParameters={"operation": "table"})
        return DataFrame(self._session._native.table(tableName, self._options, self._secrets), self._session)

    def changes(self, tableName: str) -> DataFrame:
        """The row-level changes of the table ``tableName``, over the range the options ``startingVersion`` and
        ``endingVersion``, or ``startingTimestamp`` and ``endingTimestamp``, give.

        No catalog serves change data this way yet, so valid options raise
        ``UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE``. Read a Delta table's change data feed with
        ``option("readChangeFeed", "true")`` or SQL's ``table_changes``."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        if self._schema != (None, None):
            raise AnalysisException(errorClass="_LEGACY_ERROR_TEMP_1189", messageParameters={"operation": "changes"})
        return DataFrame(self._session._native.changes(tableName, self._options), self._session)

    def orc(
        self,
        path: str | list[str],
        mergeSchema: object = None,
        pathGlobFilter: object = None,
        recursiveFileLookup: object = None,
        modifiedBefore: object = None,
        modifiedAfter: object = None,
        **options: object,
    ) -> DataFrame:
        """Reads ORC file(s) at ``path``. PySpark's parameters, in its order; one given as ``None`` is not set."""
        given = {
            "mergeSchema": mergeSchema,
            "pathGlobFilter": pathGlobFilter,
            "recursiveFileLookup": recursiveFileLookup,
            "modifiedBefore": modifiedBefore,
            "modifiedAfter": modifiedAfter,
        }
        options.update(given)
        set_options = {k: v for k, v in options.items() if v is not None}
        return self.load(path, format="orc", **set_options)

    def xml(
        self,
        path: str | list[str],
        rowTag: str | None = None,
        schema: StructType | str | None = None,
        excludeAttribute: bool | None = None,
        attributePrefix: str | None = None,
        valueTag: str | None = None,
        ignoreSurroundingSpaces: bool | None = None,
        rowValidationXSDPath: str | None = None,
        ignoreNamespace: bool | None = None,
        wildcardColName: str | None = None,
        encoding: str | None = None,
        inferSchema: bool | None = None,
        nullValue: str | None = None,
        dateFormat: str | None = None,
        timestampFormat: str | None = None,
        mode: str | None = None,
        columnNameOfCorruptRecord: str | None = None,
        multiLine: bool | None = None,
        samplingRatio: float | None = None,
        locale: str | None = None,
    ) -> DataFrame:
        """Reads XML file(s) at ``path``; ``rowTag`` names the element that holds a row. As PySpark's: the
        parameters are its own, in its order, and one given as ``None`` is not set."""
        given = {
            "rowTag": rowTag,
            "schema": schema,
            "excludeAttribute": excludeAttribute,
            "attributePrefix": attributePrefix,
            "valueTag": valueTag,
            "ignoreSurroundingSpaces": ignoreSurroundingSpaces,
            "rowValidationXSDPath": rowValidationXSDPath,
            "ignoreNamespace": ignoreNamespace,
            "wildcardColName": wildcardColName,
            "encoding": encoding,
            "inferSchema": inferSchema,
            "nullValue": nullValue,
            "dateFormat": dateFormat,
            "timestampFormat": timestampFormat,
            "mode": mode,
            "columnNameOfCorruptRecord": columnNameOfCorruptRecord,
            "multiLine": multiLine,
            "samplingRatio": samplingRatio,
            "locale": locale,
        }
        return self.load(path, format="xml", **{k: v for k, v in given.items() if v is not None})

    def jdbc(self, *args: object, **kwargs: object) -> DataFrame:
        """Not supported: there is no JDBC (``KRISHIV_UNSUPPORTED_FEATURE``)."""
        raise unsupported_feature("reading from JDBC")


class DataFrameWriter:
    """Writes a :class:`DataFrame`'s rows to files (a subset of
    ``pyspark.sql.DataFrameWriter``: ``format``/``mode``/``option``/
    ``options``/``partitionBy``/``bucketBy``/``sortBy``/``save``/
    ``saveAsTable``/``insertInto`` and the ``parquet``/``orc``/``csv``/``json``/
    ``xml``/``text`` shortcuts). ``bucketBy`` and ``sortBy`` are accepted but the engine has no
    bucketed tables: ``save`` and ``insertInto`` fail as in Spark and
    ``saveAsTable`` with ``KRISHIV_UNSUPPORTED_FEATURE``.
    ``saveAsTable`` in ``overwrite`` mode drops and recreates the table (a query
    reading it fails with ``UNSUPPORTED_OVERWRITE.TABLE``) and ``insertInto`` in
    ``overwrite`` mode is ``INSERT OVERWRITE``. Unknown formats fail with
    ``DATA_SOURCE_NOT_FOUND`` and unknown modes with ``INVALID_SAVE_MODE``."""

    def __init__(self, df: DataFrame) -> None:
        self._df = df
        self._format = "parquet"
        self._format_set = False
        self._mode = "error"
        self._options: list[tuple[str, str]] = []
        self._partition_by: list[str] = []
        self._bucket_by: tuple[int, list[str]] | None = None
        self._sort_by: list[str] | None = None
        self._cluster_by: list[str] = []

    def format(self, source: str) -> DataFrameWriter:
        _refuse_jdbc(source)
        self._format = source
        self._format_set = True
        return self

    def mode(self, saveMode: str) -> DataFrameWriter:
        self._mode = saveMode
        return self

    def option(self, key: str, value: object) -> DataFrameWriter:
        self._options.append((key, _option_text(value)))
        return self

    def options(self, **options: object) -> DataFrameWriter:
        for key, value in options.items():
            self.option(key, value)
        return self

    def partitionBy(self, *cols: str | list[str] | tuple[str, ...]) -> DataFrameWriter:
        """Names of columns to partition by; each call replaces the columns of
        the one before. Only column names (``str``) are
        accepted; ``Column`` objects raise a type error. The engine writes no
        partitioned layout, so any column fails ``save`` with
        ``KRISHIV_UNSUPPORTED_FEATURE``; an empty ``partitionBy`` is a no-op,
        as in Spark."""
        names: list[str] = []
        for c in cols:
            if isinstance(c, str):
                names.append(c)
            elif isinstance(c, list | tuple):
                for item in c:
                    if not isinstance(item, str):
                        raise not_expected_type("cols", "str", item)
                    names.append(item)
            else:
                raise not_expected_type("cols", "str", c)
        self._partition_by = names
        return self

    def bucketBy(self, numBuckets: int, col: str | list[str] | tuple[str, ...], *cols: str) -> DataFrameWriter:
        """Buckets the output by ``col`` (and ``cols``) into ``numBuckets``
        buckets. Only ``saveAsTable`` accepts it in Spark, and the engine has
        no bucketed tables (see the class doc)."""
        if not isinstance(numBuckets, int) or isinstance(numBuckets, bool):
            raise not_expected_type("numBuckets", "int", numBuckets)
        if isinstance(col, list | tuple):
            if cols:
                raise PySparkValueError(
                    errorClass="CANNOT_SET_TOGETHER", messageParameters={"arg_list": "col and cols"}
                )
            names = list(col)
        else:
            names = [col, *cols]
        for n in names:
            if not isinstance(n, str):
                raise not_expected_type("col", "str", n)
        self._bucket_by = (numBuckets, names)
        return self

    def _assert_not_bucketed(self, operation: str) -> None:
        """Spark's refusal of a bucketed save, or of ``sortBy`` without ``bucketBy``."""
        if self._bucket_by is None and self._sort_by is None:
            return
        if self._bucket_by is None:
            raise AnalysisException(errorClass="SORT_BY_WITHOUT_BUCKETING", messageParameters={}, sqlState="42601")
        code = "_LEGACY_ERROR_TEMP_1312" if self._sort_by is None else "_LEGACY_ERROR_TEMP_1313"
        raise AnalysisException(errorClass=code, messageParameters={"operation": operation})

    def clusterBy(self, col: str | list[str] | tuple[str, ...], *cols: str) -> DataFrameWriter:
        """Clusters the output by ``col`` (and ``cols``); each call replaces the columns of the one
        before. The engine has no clustered tables: ``save`` and ``saveAsTable`` then fail with
        ``KRISHIV_UNSUPPORTED_FEATURE``."""
        if isinstance(col, list | tuple):
            if cols:
                raise PySparkValueError(
                    errorClass="CANNOT_SET_TOGETHER", messageParameters={"arg_list": "col and cols"}
                )
            names = list(col)
        else:
            names = [col, *cols]
        for n in names:
            if not isinstance(n, str):
                raise not_expected_type("col", "str", n)
        self._cluster_by = names
        return self

    def sortBy(self, col: str | list[str] | tuple[str, ...], *cols: str) -> DataFrameWriter:
        """Sorts each bucket by ``col`` (and ``cols``); needs ``bucketBy``."""
        if isinstance(col, list | tuple):
            if cols:
                raise PySparkValueError(
                    errorClass="CANNOT_SET_TOGETHER", messageParameters={"arg_list": "col and cols"}
                )
            names = list(col)
        else:
            names = [col, *cols]
        for n in names:
            if not isinstance(n, str):
                raise not_expected_type("col", "str", n)
        self._sort_by = names
        return self

    def saveAsTable(
        self,
        name: str,
        format: str | None = None,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        **options: object,
    ) -> None:
        """Saves the rows as the table ``name`` (``errorifexists`` fails on an
        existing table, ``ignore`` leaves it, ``append`` adds by column name)."""
        self._write_table(False, name, format, mode, partitionBy, options)

    def insertInto(self, tableName: str, overwrite: bool | None = None) -> None:
        """Inserts the rows into the existing table ``tableName`` by position."""
        if overwrite is not None:
            self.mode("overwrite" if overwrite else "append")
        self._write_table(True, tableName, None, None, None, {})

    def _write_table(
        self,
        insert_into: bool,
        name: str,
        format: str | None,
        mode: str | None,
        partitionBy: str | list[str] | tuple[str, ...] | None,
        options: dict[str, object],
    ) -> None:
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        if format is not None:
            self.format(format)
        if mode is not None:
            self.mode(mode)
        if partitionBy is not None:
            self.partitionBy(partitionBy)
        self.options(**{k: v for k, v in options.items() if v is not None})
        self._refuse_cluster_by()
        self._df._df.write_table(
            insert_into,
            name,
            self._format if self._format_set else None,
            self._mode,
            self._options,
            self._partition_by,
            self._bucket_by,
            self._sort_by,
        )

    def save(
        self,
        path: str | None = None,
        format: str | None = None,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        **options: object,
    ) -> None:
        if format is not None:
            self.format(format)
        if mode is not None:
            self.mode(mode)
        if partitionBy is not None:
            self.partitionBy(partitionBy)
        # As PySpark's shortcuts do, skip options given as ``None``.
        self.options(**{k: v for k, v in options.items() if v is not None})
        from krishiv.sql import datasource
        from krishiv.sql.datasource import CaseInsensitiveDict

        self._refuse_cluster_by()
        entry = datasource.registered(self._df._session, self._format) if self._format_set else None
        if entry is not None:
            opts = CaseInsensitiveDict(self._options)
            if path is not None:
                opts["path"] = path
            # Spark's `saveInternal` asserts "not bucketed" first.
            self._assert_not_bucketed("save")
            if self._partition_by:
                raise unsupported_feature(
                    "DataFrameWriter.partitionBy on a Python data source (its writer receives every row)"
                )
            datasource.save(self._df._session, entry, self._df, self._mode, opts)
            return
        if path is None:
            raise not_expected_type("path", "str", path)
        self._refuse_cluster_by()
        self._df._df.write(
            self._format,
            self._mode,
            path,
            self._options,
            self._partition_by,
            self._bucket_by,
            self._sort_by,
        )

    def _refuse_cluster_by(self) -> None:
        if self._cluster_by:
            raise unsupported_feature("DataFrameWriter.clusterBy (clustered tables)")

    def orc(
        self,
        path: str,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        compression: str | None = None,
    ) -> None:
        """Writes the rows as ORC files. ``compression`` is ``zstd`` (the default), ``zlib``, ``snappy``,
        ``lz4``, ``none`` or ``uncompressed``; ``lzo`` and ``brotli`` are not supported."""
        self.save(path, format="orc", mode=mode, partitionBy=partitionBy, compression=compression)

    def jdbc(self, *args: object, **kwargs: object) -> None:
        """Not supported: there is no JDBC (``KRISHIV_UNSUPPORTED_FEATURE``)."""
        raise unsupported_feature("writing to JDBC")

    def parquet(
        self,
        path: str,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        **options: object,
    ) -> None:
        self.save(path, format="parquet", mode=mode, partitionBy=partitionBy, **options)

    def csv(
        self,
        path: str,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        **options: object,
    ) -> None:
        self.save(path, format="csv", mode=mode, partitionBy=partitionBy, **options)

    def json(
        self,
        path: str,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        **options: object,
    ) -> None:
        self.save(path, format="json", mode=mode, partitionBy=partitionBy, **options)

    def xml(
        self,
        path: str,
        rowTag: str | None = None,
        mode: str | None = None,
        partitionBy: str | list[str] | tuple[str, ...] | None = None,
        **options: object,
    ) -> None:
        """Writes the rows as XML files; ``rowTag`` is required, as in Spark."""
        if rowTag is not None:
            options["rowTag"] = rowTag
        self.save(path, format="xml", mode=mode, partitionBy=partitionBy, **options)

    def text(
        self,
        path: str,
        compression: str | None = None,
        lineSep: str | None = None,
    ) -> None:
        """Writes the rows as text files: one string column, as in Spark."""
        self.save(path, format="text", compression=compression, lineSep=lineSep)


def _option_text(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class DataFrameWriterV2:
    """Writes a :class:`DataFrame`'s rows to a table (a subset of
    ``pyspark.sql.DataFrameWriterV2``: ``using``/``option``/``options``/
    ``tableProperty``/``partitionedBy``/``clusterBy`` and the ``create``/
    ``replace``/``createOrReplace``/``append``/``overwrite``/
    ``overwritePartitions`` actions).

    Only collection happens here; the engine (``krishiv-session``'s
    ``DataFrameWriterV2``) runs the request through the same command path
    SQL uses (``CREATE TABLE ... AS SELECT`` and friends), so
    ``writeTo("t").create()`` and ``CREATE TABLE t AS SELECT ...`` run one
    code path. ``create`` fails on an existing table with
    ``TABLE_OR_VIEW_ALREADY_EXISTS``; ``append`` is ``INSERT INTO`` by
    position. File-source tables cannot be replaced, so ``replace`` and
    ``createOrReplace`` fail as ``REPLACE TABLE AS SELECT`` does
    (``UNSUPPORTED_FEATURE.TABLE_OPERATION``); ``overwrite``
    always fails with ``KRISHIV_UNSUPPORTED_FEATURE`` naming
    ``INSERT OVERWRITE``; ``overwritePartitions`` replaces the partitions
    present in the data of a Delta table (the whole table when it has no
    partitions) and fails on other tables; partitioned or clustered
    tables fail the same way, as ``CREATE TABLE ... PARTITIONED BY`` does.
    """

    def __init__(self, df: DataFrame, table: str) -> None:
        self._df = df
        self._table = table
        self._provider: str | None = None
        self._options: list[tuple[str, str]] = []
        self._properties: list[tuple[str, str]] = []
        self._partitioned_by: list[str] = []
        self._cluster_by: list[str] = []

    def using(self, provider: str) -> DataFrameWriterV2:
        if not isinstance(provider, str):
            raise not_expected_type("provider", "str", provider)
        self._provider = provider
        return self

    def option(self, key: str, value: object) -> DataFrameWriterV2:
        if not isinstance(key, str):
            raise not_expected_type("key", "str", key)
        self._options.append((key, _option_text(value)))
        return self

    def options(self, **options: object) -> DataFrameWriterV2:
        for key, value in options.items():
            self.option(key, value)
        return self

    def tableProperty(self, property: str, value: str) -> DataFrameWriterV2:
        if not isinstance(property, str):
            raise not_expected_type("property", "str", property)
        if not isinstance(value, str):
            raise not_expected_type("value", "str", value)
        self._properties.append((property, value))
        return self

    def partitionedBy(self, col: str, *cols: str) -> DataFrameWriterV2:
        """Names of columns to partition by; each call replaces the columns of
        the one before. Only column names (``str``) are accepted. The engine
        runs no partitioned tables yet, so any column fails ``create`` with
        ``KRISHIV_UNSUPPORTED_FEATURE``; ``append`` ignores them."""
        self._partitioned_by = _column_names("cols", (col, *cols))
        return self

    def clusterBy(self, col: str, *cols: str) -> DataFrameWriterV2:
        """Names of columns to cluster by; each call replaces the columns of
        the one before. Only column names (``str``) are accepted. The engine
        runs no clustered tables yet, so any column fails ``create`` with
        ``KRISHIV_UNSUPPORTED_FEATURE``; ``append`` ignores them."""
        self._cluster_by = _column_names("cols", (col, *cols))
        return self

    def create(self) -> None:
        self._df._df.write_to_table(
            self._table,
            provider=self._provider,
            options=self._options,
            properties=self._properties,
            partitioned_by=self._partitioned_by,
            cluster_by=self._cluster_by,
            mode="create",
        )

    def replace(self) -> None:
        self._df._df.write_to_table(
            self._table,
            provider=self._provider,
            options=self._options,
            properties=self._properties,
            partitioned_by=self._partitioned_by,
            cluster_by=self._cluster_by,
            mode="replace",
        )

    def createOrReplace(self) -> None:
        self._df._df.write_to_table(
            self._table,
            provider=self._provider,
            options=self._options,
            properties=self._properties,
            partitioned_by=self._partitioned_by,
            cluster_by=self._cluster_by,
            mode="createOrReplace",
        )

    def append(self) -> None:
        self._df._df.write_to_table(
            self._table,
            provider=self._provider,
            options=self._options,
            properties=self._properties,
            partitioned_by=self._partitioned_by,
            cluster_by=self._cluster_by,
            mode="append",
        )

    def overwrite(self, condition: Column | str) -> None:
        """Overwrites the rows ``condition`` selects. This always fails with
        ``KRISHIV_UNSUPPORTED_FEATURE`` naming ``INSERT OVERWRITE``; the condition (a
        :class:`Column` or SQL text) never runs."""
        if not isinstance(condition, Column | str):
            raise not_expected_type("condition", "Column or str", condition)
        self._df._df.write_to_table(
            self._table,
            provider=self._provider,
            options=self._options,
            properties=self._properties,
            partitioned_by=self._partitioned_by,
            cluster_by=self._cluster_by,
            mode="overwrite",
            condition=condition if isinstance(condition, str) else "",
        )

    def overwritePartitions(self) -> None:
        self._df._df.write_to_table(
            self._table,
            provider=self._provider,
            options=self._options,
            properties=self._properties,
            partitioned_by=self._partitioned_by,
            cluster_by=self._cluster_by,
            mode="overwritePartitions",
        )


def _column_names(arg: str, cols: tuple[object, ...]) -> list[str]:
    """Column names from ``f("a", "b")`` or ``f(["a", "b"])``; anything but
    ``str`` raises a type error, as ``DataFrameWriter.partitionBy`` does."""
    names: list[str] = []
    for c in cols:
        if isinstance(c, str):
            names.append(c)
        elif isinstance(c, list | tuple):
            for item in c:
                if not isinstance(item, str):
                    raise not_expected_type(arg, "str", item)
                names.append(item)
        else:
            raise not_expected_type(arg, "str", c)
    return names
