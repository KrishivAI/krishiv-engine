# SPDX-License-Identifier: Apache-2.0
# Adapted from apache/spark tag v4.2.0, sql/core/src/test/scala/org/apache/spark/sql/IntegratedUDFTestUtils.scala
# (Licensed to the Apache Software Foundation under the Apache License, Version 2.0; see the NOTICE file at the
# repository root).
"""The test table functions of Spark's ``udtf/udtf.sql``: the ``pythonScript`` of every entry of
``AllTestUDTFs``, copied with ``stripMargin`` applied and the Scala interpolations filled in. ``export_suite.py``
pickles them for the replay in ``crates/krishiv-udf-pool/tests/udtf_goldens.rs``.
"""

#: (registered name, class name, declared return type or None for ``analyze``, source), in Spark's order.
UDTFS: tuple[tuple[str, str, str | None, str], ...] = (
    (
        "udtf",
        "TestUDTF",
        "x int, y int",
        r"""class TestUDTF:
    def eval(self, a: int, b: int):
        if a > 0 and b > 0:
            yield a, a - b
            yield b, b - a
        elif a == 0 and b == 0:
            yield 0, 0
        else:
            ...

""",
    ),
    (
        "UDTFCountSumLast",
        "UDTFCountSumLast",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFCountSumLast:
    def __init__(self):
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()))

    def eval(self, row: Row):
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._count, self._sum, self._last

""",
    ),
    (
        "UDTFLastString",
        "UDTFLastString",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import Row, StringType, StructType
class UDTFLastString:
    def __init__(self):
        self._last = ""

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("last", StringType()))

    def eval(self, row: Row):
        self._last = row["input"]

    def terminate(self):
        yield self._last,

""",
    ),
    (
        "UDTFWithSinglePartition",
        "UDTFWithSinglePartition",
        None,
        r"""import json
from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult, OrderingColumn
from pyspark.sql.types import IntegerType, Row, StructType

@dataclass
class AnalyzeResultWithBuffer(AnalyzeResult):
    buffer: str = ""

class UDTFWithSinglePartition:
    def __init__(self):
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(initial_count, input_table):
        buffer = ""
        if initial_count.value is not None:
            assert(not initial_count.isTable)
            assert(initial_count.dataType == IntegerType())
            count = initial_count.value
            buffer = json.dumps({"initial_count": count})
        return AnalyzeResultWithBuffer(
            schema=StructType()
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            withSinglePartition=True,
            orderBy=[
                OrderingColumn("input"),
                OrderingColumn("partition_col")],
            buffer=buffer)

    def eval(self, initial_count, row):
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._count, self._sum, self._last

""",
    ),
    (
        "UDTFPartitionByOrderBy",
        "UDTFPartitionByOrderBy",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFPartitionByOrderBy:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                OrderingColumn("input")
            ],
            select=[

            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidOrderByAscKeyword",
        "UDTFInvalidOrderByAscKeyword",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidOrderByAscKeyword:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                OrderingColumn("partition_col ASC")
            ],
            select=[

            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidOrderByStringList",
        "UDTFInvalidOrderByStringList",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidOrderByStringList:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                "partition_col"
            ],
            select=[

            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidSelectExprParseError",
        "UDTFInvalidSelectExprParseError",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidSelectExprParseError:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                OrderingColumn("input")
            ],
            select=[
                SelectedColumn("unparsable")
            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidSelectExprStringValue",
        "UDTFInvalidSelectExprStringValue",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidSelectExprStringValue:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                OrderingColumn("input")
            ],
            select=[
                "partition_cll"
            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidComplexSelectExprMissingAlias",
        "UDTFInvalidComplexSelectExprMissingAlias",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidComplexSelectExprMissingAlias:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col + 1")
            ],
            orderBy=[
                OrderingColumn("RANDOM(42)")
            ],
            select=[
                SelectedColumn(name="input + 1")
            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidPartitionByAndWithSinglePartition",
        "UDTFInvalidPartitionByAndWithSinglePartition",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, PartitioningColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidPartitionByAndWithSinglePartition:
    def __init__(self):
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("last", IntegerType()),
            withSinglePartition=True,
            partitionBy=[
                PartitioningColumn("partition_col")
            ])

    def eval(self, row: Row):
        self._last = row["input"]

    def terminate(self):
        yield self._last,

""",
    ),
    (
        "UDTFInvalidPartitionByOrderByParseError",
        "UDTFInvalidPartitionByOrderByParseError",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidPartitionByOrderByParseError:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("unparsable")
            ],
            orderBy=[
                OrderingColumn("input")
            ],
            select=[

            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFInvalidOrderByWithoutPartitionBy",
        "UDTFInvalidOrderByWithoutPartitionBy",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFInvalidOrderByWithoutPartitionBy:
    def __init__(self):
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("last", IntegerType()),
            orderBy=[
                OrderingColumn("input")
            ])

    def eval(self, row: Row):
        self._last = row["input"]

    def terminate(self):
        yield self._last,

""",
    ),
    (
        "UDTFForwardStateFromAnalyze",
        "UDTFForwardStateFromAnalyze",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

@dataclass
class AnalyzeResultWithBuffer(AnalyzeResult):
    buffer: str = ""

class UDTFForwardStateFromAnalyze:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(argument):
        assert(argument.dataType == StringType())
        return AnalyzeResultWithBuffer(
            schema=StructType()
                .add("result", StringType()),
            buffer=argument.value)

    def eval(self, argument):
        pass

    def terminate(self):
        yield self._analyze_result.buffer,

""",
    ),
    (
        "UDTFForwardStateFromAnalyzeWithKwargs",
        "UDTFForwardStateFromAnalyzeWithKwargs",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

@dataclass
class AnalyzeResultWithBuffer(AnalyzeResult):
    buffer: str = ""

class UDTFForwardStateFromAnalyzeWithKwargs:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(**kwargs):
        argument = kwargs.get("argument")
        if argument is not None:
            assert(argument.dataType == StringType())
            argument_value = argument.value
        else:
            argument_value = None
        return AnalyzeResultWithBuffer(
            schema=StructType()
                .add("result", StringType()),
            buffer=argument_value)

    def eval(self, argument: str):
        pass

    def terminate(self):
        yield self._analyze_result.buffer,

""",
    ),
    (
        "UDTFPartitionByOrderByComplexExpr",
        "UDTFPartitionByOrderByComplexExpr",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFPartitionByOrderByComplexExpr:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col + 1")
            ],
            orderBy=[
                OrderingColumn("RANDOM(42)")
            ],
            select=[

            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFPartitionByOrderBySelectExpr",
        "UDTFPartitionByOrderBySelectExpr",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFPartitionByOrderBySelectExpr:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                OrderingColumn("input")
            ],
            select=[
                SelectedColumn("partition_col"), SelectedColumn("input")
            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFPartitionByOrderBySelectComplexExpr",
        "UDTFPartitionByOrderBySelectComplexExpr",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFPartitionByOrderBySelectComplexExpr:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col + 1")
            ],
            orderBy=[
                OrderingColumn("RANDOM(42)")
            ],
            select=[
                SelectedColumn("partition_col"), SelectedColumn(name="input + 1", alias="input")
            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFPartitionByOrderBySelectExprOnlyPartitionColumn",
        "UDTFPartitionByOrderBySelectExprOnlyPartitionColumn",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult, OrderingColumn, PartitioningColumn
from pyspark.sql.functions import SelectedColumn
from pyspark.sql.types import IntegerType, Row, StructType
class UDTFPartitionByOrderBySelectExprOnlyPartitionColumn:
    def __init__(self):
        self._partition_col = None
        self._count = 0
        self._sum = 0
        self._last = None

    @staticmethod
    def analyze(row: Row):
        return AnalyzeResult(
            schema=StructType()
                .add("partition_col", IntegerType())
                .add("count", IntegerType())
                .add("total", IntegerType())
                .add("last", IntegerType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ],
            orderBy=[
                OrderingColumn("input")
            ],
            select=[
                SelectedColumn("partition_col")
            ])

    def eval(self, row: Row):
        self._partition_col = row["partition_col"]
        self._count += 1
        self._last = row["input"]
        self._sum += row["input"]

    def terminate(self):
        yield self._partition_col, self._count, self._sum, self._last

""",
    ),
    (
        "UDTFPartitionByIndexingBug",
        "UDTFPartitionByIndexingBug",
        None,
        r"""from pyspark.sql.functions import (
    AnalyzeArgument,
    AnalyzeResult,
    PartitioningColumn,
    SelectedColumn,
    udtf
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructType,
)
class UDTFPartitionByIndexingBug:
    @staticmethod
    def analyze(observed: AnalyzeArgument) -> AnalyzeResult:
        out_schema = StructType()
        out_schema.add("partition_col", StringType())
        out_schema.add("double_col", DoubleType())

        return AnalyzeResult(
            schema=out_schema,
            partitionBy=[PartitioningColumn("partition_col")],
            select=[
                SelectedColumn("partition_col"),
                SelectedColumn("double_col"),
            ],
        )

    def eval(self, *args, **kwargs):
        pass

    def terminate(self):
        for _ in range(5):
            yield {
                "partition_col": None,
                "double_col": 1.0,
            }

""",
    ),
    (
        "InvalidAnalyzeMethodReturnsNonStructTypeSchema",
        "InvalidAnalyzeMethodReturnsNonStructTypeSchema",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

class InvalidAnalyzeMethodReturnsNonStructTypeSchema:
    @staticmethod
    def analyze(argument):
        return AnalyzeResult(
            schema=42)

    def eval(self, argument):
        pass

    def terminate(self):
        yield 42,

""",
    ),
    (
        "InvalidAnalyzeMethodWithSinglePartitionNoInputTable",
        "InvalidAnalyzeMethodWithSinglePartitionNoInputTable",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

class InvalidAnalyzeMethodWithSinglePartitionNoInputTable:
    @staticmethod
    def analyze(**wkargs):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StringType()),
            withSinglePartition=True)

    def eval(self, argument):
        pass

    def terminate(self):
        yield 42,

""",
    ),
    (
        "InvalidAnalyzeMethodWithPartitionByNoInputTable",
        "InvalidAnalyzeMethodWithPartitionByNoInputTable",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult, PartitioningColumn
from pyspark.sql.types import StringType, StructType

class InvalidAnalyzeMethodWithPartitionByNoInputTable:
    @staticmethod
    def analyze(**wkargs):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StringType()),
            partitionBy=[
                PartitioningColumn("partition_col")
            ])

    def eval(self, argument):
        pass

    def terminate(self):
        yield 42,

""",
    ),
    (
        "InvalidAnalyzeMethodWithPartitionByListOfStrings",
        "InvalidAnalyzeMethodWithPartitionByListOfStrings",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult, PartitioningColumn
from pyspark.sql.types import StringType, StructType

class InvalidAnalyzeMethodWithPartitionByListOfStrings:
    @staticmethod
    def analyze(**wkargs):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StringType()),
            partitionBy=[
                "partition_col"
            ])

    def eval(self, argument):
        pass

    def terminate(self):
        yield 42,

""",
    ),
    (
        "InvalidForwardStateFromAnalyzeTooManyInitArgs",
        "InvalidForwardStateFromAnalyzeTooManyInitArgs",
        None,
        r"""from dataclasses import dataclass
from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

@dataclass
class AnalyzeResultWithBuffer(AnalyzeResult):
    buffer: str = ""

class InvalidForwardStateFromAnalyzeTooManyInitArgs:
    def __init__(self, analyze_result, other_argument):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(argument):
        return AnalyzeResultWithBuffer(
            schema=StructType()
                .add("result", StringType()),
            buffer=argument.value)

    def eval(self, argument):
        pass

    def terminate(self):
        yield self._analyze_result.buffer,

""",
    ),
    (
        "InvalidNotForwardStateFromAnalyzeTooManyInitArgs",
        "InvalidNotForwardStateFromAnalyzeTooManyInitArgs",
        # A declared type: only then does the worker reach the constructor check the result file records (4.2.0: with
        # none, the registration itself fails, INVALID_UDTF_RETURN_TYPE).
        "result string",
        r"""class InvalidNotForwardStateFromAnalyzeTooManyInitArgs:
    def __init__(self, other_argument):
        pass

    def eval(self, argument):
        pass

    def terminate(self):
        yield 'abc',

""",
    ),
    (
        "InvalidEvalReturnsNoneToNonNullableColumnScalarType",
        "InvalidEvalReturnsNoneToNonNullableColumnScalarType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

class InvalidEvalReturnsNoneToNonNullableColumnScalarType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StringType(), False)
            )

    def eval(self, *args):
        yield None,

""",
    ),
    (
        "InvalidEvalReturnsNoneToNonNullableColumnArrayType",
        "InvalidEvalReturnsNoneToNonNullableColumnArrayType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructType

class InvalidEvalReturnsNoneToNonNullableColumnArrayType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", ArrayType(IntegerType(), containsNull=True), False)
            )

    def eval(self, *args):
        yield None,

""",
    ),
    (
        "InvalidEvalReturnsNoneToNonNullableColumnArrayElementType",
        "InvalidEvalReturnsNoneToNonNullableColumnArrayElementType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructType

class InvalidEvalReturnsNoneToNonNullableColumnArrayElementType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", ArrayType(IntegerType(), containsNull=False), True)
            )

    def eval(self, *args):
        yield [1, 2, None, 3],

""",
    ),
    (
        "InvalidEvalReturnsNoneToNonNullableColumnStructType",
        "InvalidEvalReturnsNoneToNonNullableColumnStructType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import IntegerType, Row, StringType, StructType

class InvalidEvalReturnsNoneToNonNullableColumnStructType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StructType().add("field", IntegerType(), False), True)
            )

    def eval(self, *args):
        yield Row(field=None),

""",
    ),
    (
        "InvalidEvalReturnsNoneToNonNullableColumnMapType",
        "InvalidEvalReturnsNoneToNonNullableColumnMapType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import IntegerType, MapType, StringType, StructType

class InvalidEvalReturnsNoneToNonNullableColumnMapType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", MapType(IntegerType(), StringType(), False), True)
            )

    def eval(self, *args):
        yield {42: None},

""",
    ),
    (
        "InvalidTerminateReturnsNoneToNonNullableColumnScalarType",
        "InvalidTerminateReturnsNoneToNonNullableColumnScalarType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import StringType, StructType

class InvalidTerminateReturnsNoneToNonNullableColumnScalarType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StringType(), False)
            )

    def eval(self, *args):
        yield 'abc',

    def terminate(self):
        yield None,

""",
    ),
    (
        "InvalidTerminateReturnsNoneToNonNullableColumnArrayType",
        "InvalidTerminateReturnsNoneToNonNullableColumnArrayType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructType

class InvalidTerminateReturnsNoneToNonNullableColumnArrayType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", ArrayType(IntegerType(), containsNull=True), False)
            )

    def eval(self, *args):
        yield [1, 2, 3, 4],

    def terminate(self):
        yield None,

""",
    ),
    (
        "InvalidTerminateReturnsNoneToNonNullableColumnArrayElementType",
        "InvalidTerminateReturnsNoneToNonNullableColumnArrayElementType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructType

class InvalidTerminateReturnsNoneToNonNullableColumnArrayElementType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", ArrayType(IntegerType(), containsNull=False), True)
            )

    def eval(self, *args):
        yield [1, 2, 3, 4],

    def terminate(self):
        yield [1, 2, None, 3],

""",
    ),
    (
        "InvalidTerminateReturnsNoneToNonNullableColumnStructType",
        "InvalidTerminateReturnsNoneToNonNullableColumnStructType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import IntegerType, Row, StringType, StructType

class InvalidTerminateReturnsNoneToNonNullableColumnStructType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", StructType().add("field", IntegerType(), False), True)
            )

    def eval(self, *args):
       yield Row(field=42),

    def terminate(self):
       yield Row(field=None),

""",
    ),
    (
        "InvalidTerminateReturnsNoneToNonNullableColumnMapType",
        "InvalidTerminateReturnsNoneToNonNullableColumnMapType",
        None,
        r"""from pyspark.sql.functions import AnalyzeResult
from pyspark.sql.types import IntegerType, MapType, StringType, StructType

class InvalidTerminateReturnsNoneToNonNullableColumnMapType:
    def __init__(self, analyze_result):
        self._analyze_result = analyze_result

    @staticmethod
    def analyze(*args):
        return AnalyzeResult(
            schema=StructType()
                .add("result", MapType(IntegerType(), StringType(), False), True)
            )

    def eval(self, *args):
       yield {42: 'abc'},

    def terminate(self):
        yield {42: None},

""",
    ),
)
