# SPDX-License-Identifier: Apache-2.0
"""A LangChain document loader over a Krishiv query."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import Any

from langchain_core.document_loaders import BaseLoader
from langchain_core.documents import Document

from langchain_krishiv._sql import connector


class KrishivLoader(BaseLoader):
    """One document per row of ``query``, streamed.

    ``content_columns`` (all by default) become ``page_content``: the value itself for one column, else a
    ``name: value`` line per column. ``metadata_columns`` (all the others by default) become ``metadata``.
    The query is the application's own and runs as written: never pass it a model's text.
    """

    def __init__(
        self,
        query: str,
        url: str | None = None,
        *,
        connect: Callable[[], Any] | None = None,
        parameters: Sequence[Any] | None = None,
        content_columns: Sequence[str] | None = None,
        metadata_columns: Sequence[str] | None = None,
        batch_size: int = 1000,
        **connect_args: Any,
    ) -> None:
        if (url is None) == (connect is None):
            raise ValueError("give either url or connect")
        if batch_size < 1:
            raise ValueError("batch_size is at least 1")
        self._connect = connect if connect is not None else connector(str(url), connect_args)
        self._query = query
        self._parameters = parameters
        self._content = None if content_columns is None else list(content_columns)
        self._metadata = None if metadata_columns is None else list(metadata_columns)
        self._batch_size = batch_size

    def lazy_load(self) -> Iterator[Document]:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(self._query, self._parameters)
            names = [c[0] for c in cursor.description or ()]
            if len(set(names)) != len(names):
                raise ValueError(f"the query has two columns of one name: {names}")
            content = names if self._content is None else self._content
            metadata = [n for n in names if n not in content] if self._metadata is None else self._metadata
            if missing := [n for n in (*content, *metadata) if n not in names]:
                raise ValueError(f"the query has no column {missing}; it has {names}")
            while rows := cursor.fetchmany(self._batch_size):
                for values in rows:
                    row = dict(zip(names, values, strict=True))
                    if len(content) == 1:
                        text = "" if row[content[0]] is None else str(row[content[0]])
                    else:
                        text = "\n".join(f"{n}: {'' if row[n] is None else row[n]}" for n in content)
                    yield Document(page_content=text, metadata={n: row[n] for n in metadata})
