# SPDX-License-Identifier: Apache-2.0
"""The SQLAlchemy dialect for Krishiv: ``krishiv:///``, ``krishiv://host:port/schema`` and ``krishivs://``.

SQLAlchemy loads it from the URL's scheme; nothing needs to be imported:

>>> import sqlalchemy
>>> with sqlalchemy.create_engine("krishiv:///").connect() as conn:
...     conn.execute(sqlalchemy.text("SELECT :a + 1"), {"a": 41}).scalar()
42
"""

from krishiv_sqlalchemy.base import KrishivDialect, KrishivTLSDialect
from krishiv_sqlalchemy.types import MAP, STRUCT, TIMESTAMP_NTZ, TINYINT, VARIANT

__all__ = ["MAP", "STRUCT", "TIMESTAMP_NTZ", "TINYINT", "VARIANT", "KrishivDialect", "KrishivTLSDialect"]
