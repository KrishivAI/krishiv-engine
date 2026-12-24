---
description: "The Krishiv Platform's Iceberg REST catalog: warehouses, namespaces and table operations."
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
| `updateTable` | `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `WRITE` on the table; for the first commit of a staged create, `CREATE TABLE` on the namespace |
| `tableExists` | `HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}` | To see the table |
| `dropTable` | `DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `MANAGE` on the table |
| `renameTable` | `POST /v1/{prefix}/tables/rename` | `MANAGE` on the table and `CREATE TABLE` on the target namespace |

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
- **Registering a table** is refused in a managed catalog: `400` with the error class `KRISHIV_REGISTER_NOT_ALLOWED`.
  External tables are not offered yet, so another catalog answers `501` to a create or a register.
- **Loading a table** takes `snapshots=refs` for only the snapshots a branch or tag points at, and answers `304` to an
  `If-None-Match` that holds the table's current `ETag`.
- **Drops go to the trash.** `dropNamespace` drops an empty namespace only; a namespace that still has tables
  is `409 NamespaceNotEmptyException`. A dropped namespace or managed table stays in the trash for 7 days in the
  open edition. Dropping an external table removes only the catalog's rows and never touches its files.
  `purgeRequested` changes neither.
- **The `system` catalog is read-only.** A write in it is `403 ForbiddenException`.
- Each call runs in one transaction of the workspace, and a write commits only if it succeeded.

## Access

Every call is made as the signed-in caller (a bearer token). A call without a credential that the platform
accepts is `401 NotAuthorizedException`.

A workspace, catalog, namespace or table that you cannot see gets the same `404` as one that does not exist, so
an answer never tells you that a hidden object exists. You get `403 ForbiddenException` when you can see the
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
  `NoSuchTableException`, `AlreadyExistsException`, `NamespaceNotEmptyException`, `BadRequestException`,
  `UnprocessableEntityException`, `NotAuthorizedException`, `ForbiddenException` or `ServiceFailureException`.
- `krishiv_error_class` is our error class, when there is one. `support_id` is the request's support id. Quote it
  when you report a problem. `details` carries facts you can act on, such as a renamed warehouse's new name, and
  is left out when empty.
