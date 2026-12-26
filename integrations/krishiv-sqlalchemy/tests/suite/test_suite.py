# SPDX-License-Identifier: Apache-2.0
"""SQLAlchemy's own dialect compliance suite (``sqlalchemy.testing.suite``)."""

from unittest import mock

from sqlalchemy.testing.suite import *  # noqa: F403

# Both create tables whose names hold quotes, spaces and brackets. Spark's session catalog takes only
# letters, digits and ``_`` (INVALID_SCHEMA_OR_RELATION_NAME).
del BizarroCharacterTest  # noqa: F821
del QuotedNameArgumentTest  # noqa: F821


class ComponentReflectionTestExtra(ComponentReflectionTestExtra):  # noqa: F405
    @testing.skip_if(lambda config: True, "a Parquet table drops NOT NULL")  # noqa: F405
    def test_nullable_reflection(self):
        pass


class ComponentReflectionTest(ComponentReflectionTest):  # noqa: F405
    def exp_columns(self, *args, **kwargs):
        # A Parquet table drops NOT NULL, so every column reflects as nullable.
        expected = super().exp_columns(*args, **kwargs)
        return {key: [col | {"nullable": mock.ANY} for col in cols] for key, cols in expected.items()}


class LongNameBlowoutTest(LongNameBlowoutTest):  # noqa: F405
    def ix(self, metadata, connection):
        config.skip_test("there is no index to reflect")  # noqa: F405
