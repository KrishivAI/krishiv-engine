# SPDX-License-Identifier: Apache-2.0
"""What Krishiv does not do, so the suite skips it, and what it does that the suite leaves off by default."""

from sqlalchemy.testing import exclusions
from sqlalchemy.testing.requirements import SuiteRequirements


def _closed(reason):
    return property(lambda self: exclusions.skip_if(lambda config: True, reason))


def _open():
    return property(lambda self: exclusions.open())


class Requirements(SuiteRequirements):
    temporary_tables = _closed("Spark has temporary views, not temporary tables")
    temp_table_reflection = _closed("no temporary tables")
    # The suite creates its temporary view along with temporary tables, so it is never there.
    temporary_views = _closed("see tests/test_dialect.py")

    foreign_keys = _closed("a Spark table has no foreign keys")
    self_referential_foreign_keys = _closed("no foreign keys")
    named_constraints = _closed("no constraints")
    implicitly_named_constraints = _closed("no constraints")
    on_update_cascade = _closed("no foreign keys")
    recursive_fk_cascade = _closed("no foreign keys")
    foreign_key_constraint_reflection = _closed("no foreign keys")
    primary_key_constraint_reflection = _closed("no primary keys")
    unique_constraint_reflection = _closed("no unique constraints")
    duplicate_key_raises_integrity_error = _closed("no unique constraints")
    index_reflection = _closed("no indexes")
    indexes_with_ascdesc = _closed("no indexes")
    reflect_indexes_with_ascdesc = _closed("no indexes")

    autoincrement_insert = _closed("no generated keys")
    autoincrement_without_sequence = _closed("no generated keys")
    implements_get_lastrowid = _closed("no row ids")

    time = _closed("krishiv.dbapi binds and returns no TIME")
    time_microseconds = _closed("no TIME")
    time_implicit_bound = _closed("no TIME")

    schemas = _open()
    comment_reflection = _open()
    views = _open()
    view_reflection = _open()
    window_functions = _open()
    ctes = _open()
    intersect = _open()
    except_ = _open()
