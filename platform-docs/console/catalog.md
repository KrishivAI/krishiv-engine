---
description: "The console's Catalog, Files and Access pages: browse tables, give access, try changes on a branch, bring back what was dropped, and work with the files in a volume."
---

# Catalog and files

**Catalog** in the console shows the catalogs, schemas, tables, views, metric views, functions and volumes of a
workspace. **Files** shows the files in its volumes, and **Access** shows who may do what. Every page lists only what you may
use. Something you have no access to is not shown, and opening its address says "Not found, or not visible to you".

## Browse

Open a catalog to see its schemas, and a schema to see its objects. If you know the name, type it under **Go to**,
for example `main.sales.orders`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/table-dark.png">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/table-light.png" alt="The page of the table samples.tpch.customer on its Columns tab, with the name and type of eight columns. The other tabs are Sample, Details, History, Branches and Grants.">
</picture>

An object opens on these tabs. Each kind of object has only the tabs that apply to it.

| Tab | For | What it shows |
|---|---|---|
| Files | volumes | The files and folders, see [Files in a volume](#files-in-a-volume) |
| Definition | metric views | The measures and dimensions, and what they are computed from, see [Metric views](#metric-views) |
| Columns | tables, views, metric views | Name, type, whether nulls are allowed, and the comment. "masked for you" marks a column whose values you do not see as stored |
| Sample | tables, views | A few rows. The sample runs on a compute you may use; if that compute is stopped, sampling starts it, and it is billed while it runs |
| Details | every object | What is recorded about the object |
| History | tables | Each commit, newest first: what was done, by whom, and the snapshot |
| Branches | managed Iceberg tables | The branches of this table, see [Branches](#branches) |
| Grants | every object | Who has access, see [Give access](#give-access) |

You can edit an object's comment if you own the object or have `MANAGE` on it. If someone else changed the object
while you were typing, the console says "Changed since you opened it" and does not overwrite their change.

### Metric views

A metric view defines measures, such as revenue, and the dimensions to group them by. Its **Definition** tab shows:

- **Measures** and **Dimensions**: the name, the expression and the type of each. If the column you use in a query has
  another name, it is shown under the name.
- **Source**: the table, view or query the measures are computed from, with a link to each object you may see.
- **Filter**: the condition on the source's rows, if the metric view has one.
- **Definition as YAML**: the text the metric view was created from.
- **Where used**: not tracked yet.

You need `READ` on the metric view to see its definition. Without it, the tab shows only how many dimensions and
measures there are. To query the metric view, you also need access to read its source.

### Go back to an earlier snapshot

On **History**, choose **Restore…** next to a commit. The console gives you the statement to run in the SQL editor;
it does not run it. A restore is a new commit, so you can undo it the same way.

## Give access

Access is only ever granted. There are no rules that deny it. A grant gives a person, team or service principal one
verb on one object and on everything inside it. The [access model](../reference/identity/access.md) lists the verbs
and roles.

To let someone read a table, they need two things:

1. `USE` on the table's catalog and schema, so that they can get to it. `USE` on the catalog covers its schemas.
2. `READ` on the table. `READ` on the schema or the catalog covers every table in it.

You can grant on an object if you have `MANAGE` on it. Use its **Grants** tab. A grant can have an end, after which
it gives nothing.

> **Draft.** The `platformd` binary does not serve grants on catalogs, schemas, tables and volumes yet, only on the
> workspace itself.

Workspace admins also have the **Access** page:

- **Members**: who is in the workspace and their role. You can add and remove members here.
- **Grants**: who holds which verb on an object, and whether it comes from the object itself, from something above it
  or from a role.
- **Check access**: why someone can or cannot do something. The answer names the grant that allows it, or what is missing.
  Asking about someone else is recorded in the audit log.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/access-dark.png">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/access-light.png" alt="The Access page on its Members tab. Each person has a role to choose: Viewer, Operator, Admin, or member without a role. Two agents are listed as Viewer.">
</picture>

## Branches

A branch is a copy of tables to try changes on. Creating one copies no data, and what you write on it does not reach
the tables themselves. A branch covers one table (the table's **Branches** tab) or all tables of the workspace
(**Branches** on the Catalog page).

| | |
|---|---|
| Name | 1 to 63 letters, digits, `-` and `_`, starting with a letter |
| How long it is kept | 14 days unless you choose otherwise, at most 90 |
| How many | At most 50 in a workspace at a time |
| Who can create one | For one table: anyone who can read it. For the workspace: anyone with `CREATE BRANCH` on it |
| Who can discard one | The person who created it, or a workspace admin |

A branch holds managed Apache Iceberg tables only. You cannot change columns or create tables on a branch, and you
cannot merge a branch back. When a branch is discarded or its time is up, what was written on it is lost.

To read or write a branch from an Iceberg client, use the warehouse name shown next to it. See the
[Iceberg REST catalog](../reference/iceberg-rest/index.md).

## Bring back something that was dropped

A dropped catalog, schema, managed table, view, metric view, function, volume or registered model is kept for 7 days
under **Recently deleted**. External tables, secrets and other kinds are deleted at once.

**Undrop** brings an object back with its grants. A catalog or schema comes back with what was dropped together with
it. If you dropped a table first and its schema later, undrop the schema, then the table.

If something else has taken the name, the console asks for a new one.

**Delete now** deletes an object for good before the 7 days are up. If the object has files, or holds something that
belongs to someone else, only a workspace admin can do this. If there is too much to delete at once, nothing is
deleted and the console says so: delete it in smaller parts.

Rename, drop and undrop keep an object's grants. Dropping needs `MANAGE` on the object. Renaming needs it too, and
moving an object to another schema also needs `CREATE` for its kind there.

## Files in a volume

> **Draft.** The `platformd` binary serves the files of a volume, but nothing yet lets you create a volume, in the
> console or through the API. Until then the menu has no **Files** entry.

A volume holds files next to your tables. **Files** lists the volumes you may read; a volume's page in the catalog
shows the same files. Reading needs `READ` on the volume, and changing files needs `WRITE`. An install without storage
for volumes has no files to show.

### Upload and download

Choose **Upload files**, or drop files on the page. They go to the folder that is open.

- At most 100 files at once, and 5 GB for each file.
- Folders cannot be dropped. Open the folder in the console and drop the files in it.
- The console must be open at its `https` address.
- If an upload stops, nothing of that file is kept. Choose **Upload again**.

**Download** gets a new link at each click. Anyone who has the link can use it for a few minutes, so do not share it.
A volume that is stored in a folder of the server gives no download links.

For these two cases, larger files and volumes in a folder, the console names the command `krishiv fs cp`. The command
line tool does not have this command yet.

### Rename, move and delete

**Rename or move** takes a new path in the same volume. A path that ends in `/` keeps the file's name. A moved file
keeps its versions. Moving a folder moves every file in it. If that stops part of the way, the console says how many
files moved, and **Retry** goes on with the rest. If something is already at the new path, the console names it, and you
choose another path.

A path can be up to 512 bytes long. The folders `.versions` and `.staging` belong to the volume and cannot be used.

If a file changed after you opened the list, the console does not delete or move it. It shows the file as it is now,
and you decide again.

### Get an earlier version back

This works for volumes that keep versions. For a volume that does not, the console says before you delete a file that
it cannot be brought back.

- **An earlier version of a file**: choose **Versions**, then **Restore**. The present version stays in the list while
  the volume holds it.
- **A file you just deleted**: choose **Undo**.
- **A file deleted earlier**: choose **Restore a deleted file** and type the path it had.

A file or version whose content the volume no longer holds cannot come back, and the list says so.
