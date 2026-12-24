# SPDX-License-Identifier: Apache-2.0
import pytest
from fake import Connection

from llama_index.readers.krishiv import KrishivReader


def test_rows_become_documents() -> None:
    connection = Connection(["id", "body"], [(1, "a"), (2, None)])
    reader = KrishivReader(connect=lambda: connection)
    documents = reader.load_data(query="q", content_columns=["body"], batch_size=1)
    assert [(d.text, d.metadata) for d in documents] == [("a", {"id": 1}), ("", {"id": 2})]
    with pytest.raises(ValueError, match="no column"):
        reader.load_data(query="q", content_columns=["nope"])
