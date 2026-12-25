# SPDX-License-Identifier: Apache-2.0
"""SQLAlchemy's dialect compliance suite, on the embedded engine or the server `--dburi` names."""

import pytest
from sqlalchemy.dialects import registry
from sqlalchemy.engine import Engine

registry.register("krishiv", "krishiv_sqlalchemy.base", "KrishivDialect")
registry.register("krishivs", "krishiv_sqlalchemy.base", "KrishivTLSDialect")
registry.register("krishiv.dbapi", "krishiv_sqlalchemy.base", "KrishivDialect")
registry.register("krishivs.dbapi", "krishiv_sqlalchemy.base", "KrishivTLSDialect")
pytest.register_assert_rewrite("sqlalchemy.testing.assertions")

from sqlalchemy.ext.compiler import compiles  # noqa: E402
from sqlalchemy.sql.dml import Delete  # noqa: E402
from sqlalchemy.testing import provision  # noqa: E402
from sqlalchemy.testing.plugin.pytestplugin import *  # noqa: E402, F403


@compiles(Delete, "krishiv")
def _delete_all_rows(element, compiler, **kw):
    # The suite empties its tables between tests; Spark has no DELETE on a Parquet table.
    if element.whereclause is None:
        return "TRUNCATE TABLE " + compiler.preparer.format_table(element.table)
    return compiler.visit_delete(element, **kw)


@provision.post_configure_engine.for_db("krishiv")
def _schemas(*args):
    engine = next(a for a in args if isinstance(a, Engine))
    with engine.connect() as conn:
        for schema in ("test_schema", "test_schema_2"):
            conn.exec_driver_sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
