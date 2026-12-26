# SPDX-License-Identifier: Apache-2.0
"""The reader."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import Any

from llama_index.core.readers.base import BaseReader
from llama_index.core.schema import Document


class KrishivReader(BaseReader):
    """One document per row of a query, streamed.

    Give the ``url`` of ``krishiv.dbapi.connect`` with its other arguments, or ``connect``, a function
    that returns a new connection.
    """

    def __init__(
        self, url: str | None = None, *, connect: Callable[[], Any] | None = None, **connect_args: Any
    ) -> None:
        if (url is None) == (connect is None):
            raise ValueError("give either url or connect")

        def open_url() -> Any:
            from krishiv import dbapi

            return dbapi.connect(url, **connect_args)

        self._connect = connect if connect is not None else open_url

    def lazy_load_data(
        self,
        query: str,
        parameters: Sequence[Any] | None = None,
        content_columns: Sequence[str] | None = None,
        metadata_columns: Sequence[str] | None = None,
        batch_size: int = 1000,
    ) -> Iterator[Document]:
        """``content_columns`` (all by default) become the text: the value itself for one column, else a
        ``name: value`` line per column. ``metadata_columns`` (the others by default) become ``metadata``.
        The query is the application's own and runs as written: never pass it a model's text.
        """
        if batch_size < 1:
            raise ValueError("batch_size is at least 1")
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(query, parameters)
            names = [c[0] for c in cursor.description or ()]
            if len(set(names)) != len(names):
                raise ValueError(f"the query has two columns of one name: {names}")
            content = names if content_columns is None else list(content_columns)
            metadata = [n for n in names if n not in content] if metadata_columns is None else list(metadata_columns)
            if missing := [n for n in (*content, *metadata) if n not in names]:
                raise ValueError(f"the query has no column {missing}; it has {names}")
            while rows := cursor.fetchmany(batch_size):
                for values in rows:
                    row = dict(zip(names, values, strict=True))
                    if len(content) == 1:
                        text = "" if row[content[0]] is None else str(row[content[0]])
                    else:
                        text = "\n".join(f"{n}: {'' if row[n] is None else row[n]}" for n in content)
                    yield Document(text=text, metadata={n: row[n] for n in metadata})
