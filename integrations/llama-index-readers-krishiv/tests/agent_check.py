# SPDX-License-Identifier: Apache-2.0
"""Reads documents from a server (``run.sh``)."""

from __future__ import annotations

import os

from krishiv import dbapi

from llama_index.readers.krishiv import KrishivReader

URL = f"krishiv://127.0.0.1:{os.environ['KRISHIV_PORT']}"


def main() -> None:
    with dbapi.connect(URL) as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE pages (id INT, body STRING) USING delta")
        cursor.execute("INSERT INTO pages VALUES (1, 'first'), (2, 'second')")

    documents = KrishivReader(URL).load_data(query="SELECT id, body FROM pages ORDER BY id", content_columns=["body"])
    assert [(d.text, d.metadata) for d in documents] == [("first", {"id": 1}), ("second", {"id": 2})]
    print("reader: ok")


if __name__ == "__main__":
    main()
