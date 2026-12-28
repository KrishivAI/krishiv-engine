---
description: "The Krishiv Data Platform's Iceberg REST catalog: warehouses, namespaces, tables and views."
---

# Iceberg REST catalog

> **Storage.** Creating a table and committing to one need a managed storage root (`KRISHIV_STORAGE_ROOT`). A server
> without one refuses both. Storage keys for clients are not served yet: a client reads and writes the files of a
> table with keys of its own.

The platform serves the [Apache Iceberg REST catalog protocol](https://iceberg.apache.org/spec/#iceberg-rest-catalog)
under `/iceberg/v1/`. Its routes follow the Iceberg specification's paths, bodies and error model, not the
[Platform API](../api/index.md)'s conventions. A client's catalog URI is the platform's address followed by
`/iceberg`.

## Warehouses

A client names a catalog with the `warehouse` parameter of `GET /v1/config`:

| `warehouse` | Catalog |
|---|---|
| `<workspace>/<catalog>` | The catalog `<catalog>` of the workspace `<workspace>`. |
| `<workspace>/workspace` | The workspace's default catalog. |
| `<workspace>/me` | The `users` catalog, which holds each person's own schema. |

The workspace's name ends at the first `/`, and the rest is the catalog's name. Names and the two aliases are
compared the way the catalog compares names. A `warehouse` without a `/` is
refused. A `share:<name>` warehouse names a share; no share is served yet, so it answers `NoSuchWarehouseException`.

`GET /v1/config` answers the Iceberg `CatalogConfig`:

- `overrides.prefix` holds the ids of the workspace and the catalog. The client puts it in the path of every
  later call (`/v1/{prefix}/...`). Because it holds ids and not names, a client keeps working when the workspace
  or the catalog is renamed.
- `endpoints` lists the operations below, so a client knows what this server supports.

If the workspace was renamed in the last 90 days, the old warehouse answers `404 NoSuchWarehouseException` with
the error class `KRISHIV_WAREHOUSE_RENAMED`, and `details` gives the new warehouse.

## Operations

| Operation | Route | Needs |
|---|---|---|
| `listNamespaces` | `GET /v1/{prefix}/namespaces` | To see the catalog |
| `createNamespace` | `POST /v1/{prefix}/namespaces` | `CREATE SCHEMA` on the catalog |
| `loadNamespaceMetadata` | `GET /v1/{prefix}/namespaces/{namespace}` | To see the namespace |
| `namespaceExists` | `HEAD /v1/{prefix}/namespaces/{namespace}` | To see the namespace |
| `updateProperties` | `POST /v1/{prefix}/namespaces/{namespace}/properties` | `MANAGE` on the namespace |
| `dropNamespace` | `DELETE /v1/{prefix}/namespaces/{namespace}` | `MANAGE` on the namespace |
| `listTables` | `GET /v1/{prefix}/namespaces/{namespace}/tables` | To see the namespace |
| `createTable` | `POST /v1/{prefix}/namespaces/{namespace}/tables` | `CREATE TABLE` on the namespace |
| `registerTable` | `POST /v1/{prefix}/namespaces/{namespace}/register` | `CREATE TABLE` on the namespace; always refused today (below) |
| `loadTable` | `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `READ` on the table |
| `loadCredentials` | `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials` | `READ` on the table; for a key that writes, `WRITE` |
| `updateTable` | `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `WRITE` on the table; for the first commit of a staged create, `CREATE TABLE` on the namespace |
| `reportMetrics` | `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics` | `READ` on the table |
| `tableExists` | `HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}` | To see the table |
| `dropTable` | `DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `MANAGE` on the table |
| `renameTable` | `POST /v1/{prefix}/tables/rename` | `MANAGE` on the table and `CREATE TABLE` on the target namespace |
| `listViews` | `GET /v1/{prefix}/namespaces/{namespace}/views` | To see the namespace |
| `createView` | `POST /v1/{prefix}/namespaces/{namespace}/views` | `CREATE VIEW` on the namespace |
| `loadView` | `GET /v1/{prefix}/namespaces/{namespace}/views/{view}` | `READ` on the view |
| `replaceView` | `POST /v1/{prefix}/namespaces/{namespace}/views/{view}` | `MANAGE` on the view; for some changes, to own it ([Views](#views)) |
| `viewExists` | `HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}` | To see the view |
| `dropView` | `DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}` | `MANAGE` on the view |
| `renameView` | `POST /v1/{prefix}/views/rename` | `MANAGE` on the view and `CREATE VIEW` on the target namespace |
| `commitTransaction` | `POST /v1/{prefix}/transactions/commit` | For each table, as for `updateTable` |

- **Namespaces have one level.** A namespace is a schema of the catalog. A request that would create a
  nested namespace, or a table in one (also by a rename into it), is refused with `400`. A request that
  names one as existing, such as a load, a commit or the source of a rename, gets `404`: `NoSuchTableException` for a table in it, `NoSuchNamespaceException` for the namespace. Spark
  relies on this to read metadata tables such as `ns.table.snapshots`. Listing with a `parent` returns no
  namespaces, and an unknown `parent` is `NoSuchNamespaceException`.
- **Properties.** `createNamespace` stores the namespace's properties. `updateProperties` answers `updated`,
  `removed` and `missing`, and a key that is both updated and removed in one request is refused with
  `422 UnprocessableEntityException`.
- **Lists** follow `pageToken`, `pageSize` and `next-page-token`, and return only what you can see. A page
  holds at most 1,000 items: a larger `pageSize` is cut to 1,000 (unlike the Platform API, which refuses it),
  and a `pageSize` below 1 is `400`. Without a `pageSize` a page holds 1,000, so a client that ignores
  `next-page-token` still sees up to 1,000 items. Items you cannot see take no place in a page, however many
  of them there are.
- **Creating a table** makes a managed table in the workspace's own folder. A `location` elsewhere is `400` with the
  error class `KRISHIV_MANAGED_LOCATION_NOT_ALLOWED`. With `stage-create`, the table exists from the client's first
  commit.
- **Committing to several tables** with `commitTransaction` is all or nothing: every table moves, or none does. A
  request names 1 to 20 tables of one catalog, each once and by its `identifier`; other lists are `400`. A table with
  `requirements` and no `updates` stays as it is, and the commit is refused if another commit changes it first. A
  quota is checked against what all the tables add together. When one table is the reason for a refusal,
  `details.table` names it; a quota that only the tables together go over has no `details.table`. The warehouse of a
  branch does not offer this operation.
- **Registering a table** is refused in a managed catalog: `400` with the error class `KRISHIV_REGISTER_NOT_ALLOWED`.
  External tables are not offered yet, so another catalog answers `501` to a create or a register.
- **Loading a table** takes `snapshots=refs` for only the snapshots a branch or tag points at, and answers `304` to an
  `If-None-Match` that holds the table's current `ETag`.
- **Storage keys.** For a managed table in an object store, `loadTable` with the header
  `X-Iceberg-Access-Delegation: vended-credentials`, or `loadCredentials`, gives the client a key for the table's files
  when the install offers them: [Keys for a table's files](../install.md#keys-for-a-tables-files).
- **Reporting metrics** adds a scan's numbers of data files, delete files, skipped files, bytes and planning time to the
  table's sums for the day (UTC), which are kept for 90 whole days. The filter, the field names and the metadata of a
  report are not stored. A commit's report is accepted and not stored, and so is a report type this version does not
  know. A report is at most 1 MiB. Under load a report can be dropped; the answer is `204` in each case.
- **Drops go to the trash.** `dropNamespace` drops an empty namespace only; a namespace that still has tables
  is `409 NamespaceNotEmptyException`. A dropped namespace, managed table or view stays in the trash for 7 days in the
  open edition. Dropping an external table removes only the catalog's rows and never touches its files.
  `purgeRequested` changes neither.
- **The `system` catalog is read-only.** A write in it is `403 ForbiddenException`.
- Each call runs in one transaction of the workspace, and a write commits only if it succeeded.

## Views

A view is a stored query. The catalog keeps its text as the client sent it and does not run or check it.

- **Names.** Views and tables of a namespace share their names: a create or a rename to a name that either has is
  `409 AlreadyExistsException`, also when you cannot see the object that has it. A view is in no list of tables, and
  `loadTable` on its name is `404`; the same holds for a table on the view routes.
- **Whose rights the text runs with.** The property `security` is `definer` (the owner's rights, the default) or
  `invoker` (the reader's). Any other value is `400`. The catalog stores the choice, and an engine has to apply it:
  a client such as Spark or Trino runs the text itself, with the rights of the person who signed in.
- **Changes that only the owner makes.** On a `definer` view, only its owner changes which version is current
  (a new text, a new default namespace or catalog, or going back to an older version). Only the owner changes `security`,
  in either direction. Anyone else with `MANAGE` gets `403 ForbiddenException`; other properties are open to them.
- **A replace that changes nothing** is `200` with the view as it is, and leaves no audit record.
- **Views without metadata.** A view that was not made through these routes is in the list, but loading or replacing it
  is `404`.
- **Dialects.** A version holds one text per SQL dialect. A view without a `spark` text is stored and shown.
- **Limits.** A text holds at most 256 KiB, and the whole metadata 1 MiB. A view keeps at most its last 10 versions.
- **Two changes at once.** A replace that builds on a version that is no longer the newest, or whose
  `assert-view-uuid` names another view, is `409 CommitFailedException`. Load the view and try again.
- **`metadata-location` names no file.** The metadata is in the platform's database, and clients read it from the
  answer itself. The location changes with every change of the view, so a client can compare it, but a program that opens
  it finds nothing, and another catalog cannot take the view over with `registerView`. Create it there from its text.
  The platform does not serve `registerView`.

## Access

Every call is made as the signed-in caller (a bearer token). A call without a credential that the platform
accepts is `401 NotAuthorizedException`.

A workspace, catalog, namespace, table or view that you cannot see gets the same `404` as one that does not exist, so
a lookup never tells you that a hidden object exists. The exception is a create or a rename to a name that a hidden
table or view has: it is `409`, because the name is taken. You get `403 ForbiddenException` when you can see the
object but lack the privilege the operation needs (the table above). A write, a register or a load
whose `404` hides such an object leaves a `denied` record of it in the audit log for administrators; the answer does
not tell the caller.

## Errors

Errors use the Iceberg `ErrorModel`, wrapped in `{"error": {...}}`, with three fields of our own:

```json
{
  "error": {
    "message": "the namespace `sales` does not exist",
    "type": "NoSuchNamespaceException",
    "code": 404,
    "support_id": "4bf92f3577b34da6a3ce929d0e0e4736"
  }
}
```

- `type` is the exception name that Iceberg clients map: `NoSuchWarehouseException`, `NoSuchNamespaceException`,
  `NoSuchTableException`, `NoSuchViewException`, `AlreadyExistsException`, `CommitFailedException`,
  `NamespaceNotEmptyException`, `BadRequestException`,
  `UnprocessableEntityException`, `NotAuthorizedException`, `ForbiddenException` or `ServiceFailureException`.
- `krishiv_error_class` is our error class, when there is one. `support_id` is the request's support id. Quote it
  when you report a problem. `details` carries facts you can act on, such as a renamed warehouse's new name, and
  is left out when empty.
