# SPDX-License-Identifier: Apache-2.0
"""A stand-in for a ``krishiv.dbapi`` connection, so these tests need no engine."""

from __future__ import annotations

from typing import Any


class Cursor:
    def __init__(self, owner: Connection) -> None:
        self.owner = owner
        self.left = list(owner.rows)
        self.description = [(n,) for n in owner.names] or None

    def execute(self, sql: str, parameters: Any = None) -> None:
        self.owner.ran.append(sql)

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        taken, self.left = self.left[:size], self.left[size:]
        return taken

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        pass


class Connection:
    def __init__(self, names: list[str], rows: list[tuple[Any, ...]]) -> None:
        self.names, self.rows, self.ran = names, rows, list[str]()

    def cursor(self) -> Cursor:
        return Cursor(self)

    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *exc: object) -> None:
        pass
