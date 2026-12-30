# SPDX-License-Identifier: Apache-2.0
"""The query tags of a statement: the dbt run, the node and the task that sent it."""

from dbt_common.invocation import get_invocation_id

# What the server takes for one tag.
_MAX_BYTES = 1024
# The connection of a node is named by its unique_id; other connections ("master", listings) are no node's.
_NODES = ("model.", "seed.", "snapshot.", "test.", "unit_test.")


def _tag(kind: str, value: str) -> str:
    """``kind:value``, in what a header and the server's tag rules take: printable ASCII, no comma, no end space."""
    text = "".join(c if " " <= c <= "~" and c != "," else "_" for c in f"{kind}:{value}")
    return text[:_MAX_BYTES].rstrip(" ")


def query_tags(node: str | None, task: str | None) -> list[str]:
    """The tags for what ``node`` (a unique_id or a connection name) runs."""
    tags = [_tag("dbt-run", get_invocation_id())]
    if node is not None and node.startswith(_NODES):
        tags.append(_tag("dbt-model", node))
    if task:
        tags.append(_tag("dbt-task", task))
    return tags
