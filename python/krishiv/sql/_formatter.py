# SPDX-License-Identifier: Apache-2.0
"""``spark.sql(text, **kwargs)``: the replacement fields of the text, as PySpark's ``SQLStringFormatter`` fills them
(Spark 4.2.0): a DataFrame becomes a temporary view that lives while the statement is analyzed, a plain column its
name, a ``str`` a quoted literal, and anything else is formatted by Python."""

from __future__ import annotations

import string
import uuid
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from krishiv.errors import PySparkValueError
from krishiv.sql.column import Column
from krishiv.sql.dataframe import DataFrame

if TYPE_CHECKING:
    from krishiv.sql.session import SparkSession


class SQLStringFormatter(string.Formatter):
    """Formats the text of one ``sql`` call; :meth:`clear` drops the views it made."""

    def __init__(self, session: SparkSession) -> None:
        self._session = session
        #: Each DataFrame the text reads, with the name of its view.
        self.views: list[tuple[DataFrame, str]] = []

    def get_field(self, field_name: str, args: Sequence[Any], kwargs: Mapping[str, Any]) -> Any:
        value, first = super().get_field(field_name, args, kwargs)
        return self._convert(value, field_name), first

    def _convert(self, value: Any, field_name: str) -> Any:
        if isinstance(value, Column):
            reference = value._c.plain_reference_sql()
            if reference is None:
                raise PySparkValueError(
                    errorClass="VALUE_NOT_PLAIN_COLUMN_REFERENCE",
                    messageParameters={"val": str(value), "field_name": field_name},
                )
            return reference
        if isinstance(value, DataFrame):
            for frame, name in self.views:
                if frame is value:
                    return name
            name = f"_krishiv_{uuid.uuid4().hex}"
            value.createOrReplaceTempView(name)
            self.views.append((value, name))
            return name
        if isinstance(value, str):
            escaped = value.replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'"
        return value

    def clear(self) -> None:
        for frame, name in self.views:
            # The view was registered in the frame's own session, which need not be this one.
            frame.sparkSession.catalog.dropTempView(name)
        self.views = []
