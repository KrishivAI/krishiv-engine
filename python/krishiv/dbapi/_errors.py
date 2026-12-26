# SPDX-License-Identifier: Apache-2.0
"""The PEP 249 exceptions, and how engine and Flight SQL errors become them."""

from __future__ import annotations

import re
from typing import Any


class Warning(Exception):
    """Important warnings (PEP 249); the driver raises none."""


class Error(Exception):
    """The base of every error the driver raises. ``error_class`` and ``sqlstate`` are Spark's, or ``None``
    for an error the driver raises itself."""

    def __init__(self, message: str, error_class: str | None = None, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.error_class = error_class
        self.sqlstate = sqlstate


class InterfaceError(Error):
    """Misuse of the driver, such as a closed connection or cursor."""


class DatabaseError(Error):
    """An error of the engine or the server."""


class DataError(DatabaseError):
    """A value that cannot be processed (SQLSTATE class 22)."""


class OperationalError(DatabaseError):
    """A failure of the connection or of the engine's resources."""


class IntegrityError(DatabaseError):
    """A constraint violation (SQLSTATE class 23)."""


class InternalError(DatabaseError):
    """An engine defect (SQLSTATE class XX)."""


class ProgrammingError(DatabaseError):
    """A wrong statement or parameter list (SQLSTATE class 42)."""


class NotSupportedError(DatabaseError):
    """A feature or type the driver or engine does not have (SQLSTATE class 0A)."""


_BY_CLASS_CODE: dict[str, type[DatabaseError]] = {
    "0A": NotSupportedError,
    "08": OperationalError,
    "22": DataError,
    "23": IntegrityError,
    "40": OperationalError,
    "42": ProgrammingError,
    "53": OperationalError,
    "54": OperationalError,
    "57": OperationalError,
    "XX": InternalError,
}

#: The statement ran and only its result is lost: retrying it would run it twice, so never an
#: ``OperationalError``, which callers retry.
_RAN_WITHOUT_RESULT = "the statement ran"

_RENDERED = re.compile(r"\[(?P<class>[A-Z][A-Z0-9_.]+)\](?:.*?SQLSTATE: (?P<state>[0-9A-Z]{5}))?", re.DOTALL)


def build(message: str, error_class: str | None, sqlstate: str | None) -> DatabaseError:
    """The exception for an error with this class and SQLSTATE."""
    if error_class == "KRISHIV_FLIGHT_SQL_RESULT_NOT_STORED" or _RAN_WITHOUT_RESULT in message:
        kind: type[DatabaseError] = DatabaseError
    elif sqlstate == "HY008":
        kind = OperationalError
    else:
        kind = _BY_CLASS_CODE.get((sqlstate or "")[:2], DatabaseError)
    return kind(message, error_class, sqlstate)


def part_way(error: DatabaseError, note: str, some_ran: bool) -> DatabaseError:
    """``error`` of an ``executemany``, saying how far it got. Not an ``OperationalError`` once statements
    may have run: callers retry those, which would run them twice."""
    kind = DatabaseError if some_ran and isinstance(error, OperationalError) else type(error)
    return kind(f"{error} ({note})", error.error_class, error.sqlstate)


def from_engine(error: BaseException) -> Error | None:
    """The PEP 249 form of an embedded engine error, or ``None`` when it is not one."""
    from krishiv.errors import PySparkException

    if not isinstance(error, PySparkException):
        return None
    return build(str(error), error.getCondition(), error.getSqlState())


def from_adbc(error: BaseException) -> Error:
    """The PEP 249 form of an error from the Flight SQL driver or its Arrow stream."""
    message = str(error)
    trailers: dict[str, str] = {}
    for key, value in getattr(error, "details", None) or ():
        text = value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)
        trailers[str(key).lower()] = text
    error_class = trailers.get("x-krishiv-error-class")
    sqlstate = trailers.get("x-krishiv-sqlstate")
    if error_class is None and (found := _RENDERED.search(message)):
        error_class, sqlstate = found["class"], sqlstate or found["state"]
    if error_class is not None:
        return build(message, error_class, sqlstate)
    status: Any = getattr(error, "status_code", None)
    name = getattr(status, "name", "")
    if _RAN_WITHOUT_RESULT in message:
        return DatabaseError(message)
    if name == "UNAUTHORIZED":
        return ProgrammingError(message)
    if name in ("UNAUTHENTICATED", "IO", "TIMEOUT", "CANCELLED") or isinstance(error, OSError):
        return OperationalError(message)
    return DatabaseError(message, None, None)
