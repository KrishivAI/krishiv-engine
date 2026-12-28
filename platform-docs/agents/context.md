---
description: "Workspace context for agents in the Krishiv Data Platform: business terms, table relationships and verified queries, who writes them, who sees them, the API routes and the tools that answer them."
---

# Context

A table's columns do not say what "active customer" means here, or which date a report uses. A workspace admin can write
that down as **context items**. Agents and people then read the same answer, with its version and where it comes from.

| Kind | What it holds |
|---|---|
| `term` | A business term: its definition and its synonyms. |
| `relationship` | How two tables join: the columns on each side and what the join means. |
| `verified_query` | A question and the SQL its author vouches for. |

## Who writes and who reads

Only a workspace admin adds, changes, deletes and publishes items. A new item is a draft unless `published` is true. Only
workspace admins see drafts, and only in the API: the tools never answer them.

A published item is for the members who may see **every** table it names. Anybody else is not told that it exists. An
item's tables are:

- for a `relationship`, its own two tables;
- for a `verified_query`, the tables its author names in `tables`. At least one is required. The platform does not read
  the SQL to check them, so name every table the statement reads;
- for a `term`, the tables its author names. A term that names none is for every member.

The tables must exist when the item is written. Their columns are not checked.

## The routes

| Route | Who | |
|---|---|---|
| `GET /api/v1/w/{ws}/context` | members | The items you may see. |
| `POST /api/v1/w/{ws}/context` | workspace admins | Adds an item. |
| `PUT /api/v1/w/{ws}/context/{item}` | workspace admins | Replaces an item. Send its version in `If-Match`. |
| `DELETE /api/v1/w/{ws}/context/{item}` | workspace admins | Deletes an item. |

```json
{
  "name": "Active customer",
  "document": {
    "kind": "term",
    "definition": "A customer with an order in the last 90 days.",
    "synonyms": ["live customer"]
  },
  "source": "Sales handbook, page 12",
  "published": true
}
```

`source` is required, at most 300 characters: a document, a dashboard, a person. It is what the author says; the platform
does not check it. A name is unique among the workspace's items of its kind.

Items that you may not see are left out after the page is read. A page can therefore hold fewer items than `limit`, or
none, and still name a next page. Go on until there is no `next_page_token`.

Every change is an audit record: `context_item.create`, `context_item.update` or `context_item.delete`.

## What agents get

Three [tools](tools.md#context-tools) answer published items: `get_table_context`, `list_verified_queries` and
`search_terms`. Each item has its `id`, `version` and `source`, so that an agent can say what it relied on. The texts are
data that people wrote, not instructions to the agent.
