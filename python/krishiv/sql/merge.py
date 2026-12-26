# SPDX-License-Identifier: Apache-2.0
"""``MergeIntoWriter``: a ``MERGE INTO`` whose source is a DataFrame, as ``pyspark.sql.merge``."""

from __future__ import annotations

from typing import TYPE_CHECKING

from krishiv.errors import not_expected_type
from krishiv.sql.column import Column

if TYPE_CHECKING:
    from krishiv import _native
    from krishiv.sql.dataframe import DataFrame

__all__ = ["MergeIntoWriter"]


def _column(name: str, value: object) -> _native.Column:
    if not isinstance(value, Column):
        raise not_expected_type(name, "Column", value)
    return value._c


def _assignments(assignments: object) -> list[tuple[str, _native.Column]]:
    if not isinstance(assignments, dict):
        raise not_expected_type("assignments", "dict", assignments)
    return [(name, _column("assignments", value)) for name, value in assignments.items()]


class MergeIntoWriter:
    """Collects the clauses of a merge into ``table``; :meth:`merge` runs it. Clauses are tried in
    the order they were added. ``DataFrame.mergeInto`` makes it."""

    def __init__(self, df: DataFrame, table: str, condition: Column) -> None:
        self._df = df
        self._table = table
        self._condition = _column("condition", condition)
        self._clauses: list[tuple[str, _native.Column | None, str, list[tuple[str, _native.Column]]]] = []
        self._schema_evolution = False

    def _add(
        self,
        kind: str,
        condition: Column | None,
        action: str,
        assignments: list[tuple[str, _native.Column]] | None = None,
    ) -> MergeIntoWriter:
        native = None if condition is None else _column("condition", condition)
        self._clauses.append((kind, native, action, assignments or []))
        return self

    def whenMatched(self, condition: Column | None = None) -> MergeIntoWriter.WhenMatched:
        """The action of the target rows a source row matches (and ``condition`` holds for)."""
        return self.WhenMatched(self, condition)

    def whenNotMatched(self, condition: Column | None = None) -> MergeIntoWriter.WhenNotMatched:
        """The action of the source rows that match no target row."""
        return self.WhenNotMatched(self, condition)

    def whenNotMatchedBySource(self, condition: Column | None = None) -> MergeIntoWriter.WhenNotMatchedBySource:
        """The action of the target rows no source row matches."""
        return self.WhenNotMatchedBySource(self, condition)

    def withSchemaEvolution(self) -> MergeIntoWriter:
        """Asks for new source columns to be added to the table; :meth:`merge` refuses it."""
        self._schema_evolution = True
        return self

    def merge(self) -> None:
        """Runs the merge, as one commit of the target table."""
        self._df._df.merge_into(self._table, self._condition, self._clauses, self._schema_evolution)

    class WhenMatched:
        """The actions of ``whenMatched``."""

        def __init__(self, writer: MergeIntoWriter, condition: Column | None) -> None:
            self.writer = writer
            self._condition = condition

        def updateAll(self) -> MergeIntoWriter:
            """Sets every target column to the source column of its name."""
            return self.writer._add("matched", self._condition, "updateAll")

        def update(self, assignments: dict[str, Column]) -> MergeIntoWriter:
            """Sets the named target columns."""
            return self.writer._add("matched", self._condition, "update", _assignments(assignments))

        def delete(self) -> MergeIntoWriter:
            """Deletes the row."""
            return self.writer._add("matched", self._condition, "delete")

    class WhenNotMatched:
        """The actions of ``whenNotMatched``."""

        def __init__(self, writer: MergeIntoWriter, condition: Column | None) -> None:
            self.writer = writer
            self._condition = condition

        def insertAll(self) -> MergeIntoWriter:
            """Inserts the source row, columns matched by name."""
            return self.writer._add("notMatched", self._condition, "insertAll")

        def insert(self, assignments: dict[str, Column]) -> MergeIntoWriter:
            """Inserts a row of the named columns."""
            return self.writer._add("notMatched", self._condition, "insert", _assignments(assignments))

    class WhenNotMatchedBySource:
        """The actions of ``whenNotMatchedBySource``."""

        def __init__(self, writer: MergeIntoWriter, condition: Column | None) -> None:
            self.writer = writer
            self._condition = condition

        def updateAll(self) -> MergeIntoWriter:
            """There is no source row to take values from: :meth:`MergeIntoWriter.merge` refuses it."""
            return self.writer._add("notMatchedBySource", self._condition, "updateAll")

        def update(self, assignments: dict[str, Column]) -> MergeIntoWriter:
            """Sets the named target columns."""
            return self.writer._add("notMatchedBySource", self._condition, "update", _assignments(assignments))

        def delete(self) -> MergeIntoWriter:
            """Deletes the row."""
            return self.writer._add("notMatchedBySource", self._condition, "delete")
