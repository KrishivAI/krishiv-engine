---
description: "The console's Data pages: browse tables and files, give access, try changes on a branch, bring back what was dropped, and work with the files in a volume."
---

# Data and files

**Data** in the console has two tabs. **Tables** shows the tables and views you may use, and **Files** the files in
volumes and your own. The tree at the left has everything: catalogs, schemas, tables, views, metric views, functions
and volumes. Every page lists only what you may use. Something you have no access to is not shown, and opening its
address says "Not found, or not visible to you".

## The catalogs a new workspace has

| Catalog | What is in it |
|---|---|
| Named after the workspace | Your tables. It starts with the schema `shared` |
| `users` | One schema for each person, `users.<name>`, with the volume `files`. The person owns it |
| `admin` | Empty at first |
| `system` | Holds what the workspace keeps for itself |

The person who made the workspace owns these catalogs. A workspace made before an upgrade gets them after it. If a
catalog already has one of these names, it is left as it is and that default is not made. A default catalog that you
drop is not made again, and renaming the workspace does not rename its catalog.

## Browse

**Data** in the menu opens **Tables**: every table and view you may use, under its schema. The line below a table's name
says how many rows it has and when its data last changed. Where that is not known, it says the table's comment or
what kind of object it is.

Choose a table to see its columns, what uses it and who can read it beside the list. On a phone these details are a
page of their own. **Open** goes to the table's full page, and **Query** opens a query of it in SQL.

External databases and connections are at the end of the list. If you may create tables, **Add data** starts from a
file, see [Load data](load-data.md). The menu "…" beside it has the rest: a new catalog, a connection, branches, what
was deleted, tags and secrets, as far as you may use them.

In the tree, open a catalog to see its schemas, and a schema to see its objects. If you know the name, type it under
**Go to**, for example `main.sales.orders`.

> **Draft.** A compute learns which catalogs there are when it starts. To use a new catalog in SQL on a compute that was
> already running, [stop and start the compute](computes-and-cost.md#start-stop-and-delete). SQL can only use a catalog
> whose name has the letters a to z (upper or lower case), digits and `_`, and does not start with a digit. The names
> `spark_catalog`, `system`, `delegation` and `vended` do not work either. A catalog with another name, such as one with
> a hyphen, is listed here, but no statement finds it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/table-dark.png">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/table-light.png" alt="The page of the table samples.tpch.customer on its Columns tab, with the name and type of eight columns. The other tabs are Sample, Details, History, Branches and Grants.">
</picture>

### The page of a table or a view

A table or a view opens on its columns. Above them stand how many rows it has, when it last changed, and its comment.
**Query** opens a new query with the object's name in it. The link above the name leads back to the schema.

| Tab | For | What it shows |
|---|---|---|
| Columns | tables, views | Name, type and comment, "not null" where nulls are not allowed, and "masked for you" where you do not see the values as stored. With 12 columns or more, **Find a column** searches names, types and comments |
| Data | tables, views | The first 100 rows. A compute you may use reads them. If that compute is stopped, the tab asks before it starts it, because it is billed while it runs |
| Definition | views | The SQL, see [Views and functions](#views-and-functions) |
| History | tables | What changed, when and by whom, newest first; below it how the table grew |
| Lineage | tables, views | What the object comes from and what uses it, see [Lineage](#lineage) |
| Access | tables, views | Who has access, see [Give access](#give-access) |

The menu **…** beside the name has the rest:

- **Share**, if you have `MANAGE`, **Copy link** and **Copy name**.
- **Edit comment**, if you own the object or have `MANAGE` on it. If someone else changed the object while you were
  typing, the console says "Changed since you opened it" and does not overwrite their change.
- **Health**, for tables, see [Table health](#table-health), and **Branches**, for managed Iceberg tables, see
  [Branches](#branches).
- **Details**: rows, size, owner, whether you can read the data or only see that the object exists, the format and where
  the files are. If the number of rows or the size is not known, it says "Unknown" and why.
- **Rename** and **Drop**.

### The pages of other objects

A volume opens on **Files**, see [Files in a volume](#files-in-a-volume). A metric view, a function and the other kinds
open on **Overview**, with the owner, the comment and what the object is connected to: its schema, what a metric view
reads from, and who has access. **Definition** says what a metric view or a function is made of, see
[Metric views](#metric-views) and [Views and functions](#views-and-functions). A metric view also has **Columns** and
**Lineage**. **Access** and **Details** are tabs of their own.

### Certified and deprecated

A table, view, materialized view or streaming table can carry a mark that tells people whether to rely on it. The mark
is shown beside the name, and the page says who set it, when and why.

| Mark | Meaning |
|---|---|
| Certified | People can rely on it |
| Certified, then changed | The columns, the owner or the view's definition changed after it was certified. New data does not count as a change |
| Deprecated | People should stop using it. The page can name what to use instead |

To set or remove the mark, open the object's menu and choose **Certify or deprecate**. Give a reason of up to 2,000
characters; everyone who can see the object can read it. The menu has this entry only if you may certify, which takes:

- `READ` on the object, and
- `WRITE` on the tag `krishiv.certification`, which Krishiv makes in every workspace. `MANAGE` on the workspace covers
  it. To let someone else certify, grant them `WRITE` on the tag with the
  [grants API](../reference/identity/access.md#verbs-and-grants); the console has no page for that grant.

Only people can certify. Agents and service principals are refused.

### Metric views

A metric view defines measures, such as revenue, and the dimensions to group them by. Its **Definition** tab shows:

- **Measures** and **Dimensions**: the name, the expression and the type of each. If the column you use in a query has
  another name, it is shown under the name.
- **Source**: the table, view or query the measures are computed from, with a link to each object you may see.
- **Filter**: the condition on the source's rows, if the metric view has one.
- **Definition as YAML**: the text the metric view was created from.

You need `READ` on the metric view to see its definition. Without it, the tab shows only how many dimensions and
measures there are. To query the metric view, you also need access to read its source.

### Lineage

The **Lineage** tab has two lists: **Comes from**, the objects this one is made from, and **Used by**, the objects that
use it. **Whole picture** opens a graph of three steps each way, and a table with the same content. Choose **+** on a card
to see one step more. On a phone only the table is shown.

- The tab names what is recorded, such as notebooks and SQL, and since when, and what is not recorded. An object with no
  lineage may still be in use by something that is not recorded.
- You see only objects you may see. A connection that runs through others says "through objects you cannot see".
- **Used by** lists the views whose stored definition reads the object, with the time of the oldest analysis shown, and
  then the other objects that were seen to be made from it. It names the views that are not fully analysed, and what is not
  looked at: saved queries, dashboards, jobs, single queries, Python tasks and clients outside the platform.
- **Check a change** lists what dropping or renaming the object, or dropping one of its columns, would affect. It
  changes nothing. Lineage is recorded for whole objects, so the list for a column has everything that depends on the
  object, also what does not use that column.

**Rename** and **Drop** on the page of a table, view or metric view show the same list before they go ahead. If the
list cannot be read, the console says so and you can go on without it. What can be undone is under
[Bring back something that was dropped](#bring-back-something-that-was-dropped).

### Views and functions

The **Definition** tab of a view shows its SQL, once for each SQL dialect it was saved in. You need `READ` on the view
to see it. The definition of a materialized view is not shown yet.

The **Definition** tab of a function shows its inputs, what it returns and its language if you have `RUN` on it. Its
code needs `MANAGE`.

**Runs with** says whose access is used for what the view or function reads:

- **The owner's access**: people who use it need no access to what it reads.
- **The caller's access**: people who use it also need access to what it reads.

### Connections

The page of a connection shows its port, when it was created and the name of the secret that holds the password. The
password itself is never shown.

### Go back to an earlier snapshot

On **History**, choose **Restore…** next to an earlier change. The console gives you the statement to run in the SQL editor;
it does not run it. A restore is a new commit, so you can undo it the same way.

### Table health

A table that is written often collects small files, delete files and old snapshots, and reads get slower. **Health**, in
the table's menu, shows how far that has gone:

- **Grade** and **Score**: A (very good) to F (very poor), from a score of 0 to 100. Each check with a warning takes 8
  off the score, and each critical one takes 20 off.
- **Figures from**: when the commit was made that the figures come from.
- **Reasons**: each check that is over its limit, worst first, with what was measured, the limit and what to do.

| Check | Warning | Critical |
|---|---|---|
| Small files: under 16 MiB on average | over 1,000 files | over 10,000 files |
| Many files: data files | over 500,000 | over 1,000,000 |
| Delete files, compared with the data files | over 10% | over 30% |
| Snapshots | over 1,000 | over 10,000 |
| Manifests | over 1,000 | over 10,000 |
| Orphan files, as a share of the table's bytes | over 5% | over 20% |

A check marked "Not known" could not be made, and the row says why. The table then has no grade, and the tab shows the
numbers that are known. This happens when the last commit has no file counts on record (the next commit brings them),
when its numbers contradict each other, and when the table's metadata or manifest list cannot be read or is too large.
Orphan files are not measured yet: they take nothing off, so the score is the best the table can have.

The grade only reports: it changes nothing in the table. You need `READ` on the table to see it.

#### Automatic cleanup

Below the grade, the **Health** tab shows what Krishiv may remove from the table. The settings are saved, but no
cleanup runs yet: it comes with a later release.

| Setting | Default | Allowed |
|---|---|---|
| Remove old snapshots | On | On or off |
| Days to keep a snapshot | 7 | 1 to 3,650 |
| Newest snapshots to keep, whatever their age | 1 | 1 to 10,000 |
| Delete orphan files | Off | On or off |
| Days before an orphan file may be deleted | 7 | 7 to 3,650 |

A workspace admin sets the values for the whole workspace under **Settings**. A table takes each value from the
workspace unless it has its own, and each setting says where its value comes from. To go back to the inherited value,
empty the field, or choose the first item of the list. A table's number may be lower or higher than its workspace's, as
long as it is in the allowed range.

Orphan files are files in the table's folder that no snapshot names. Before you turn on their deletion, the console
asks: deleted files cannot be brought back.

You need `READ` on a table to see its settings and `MANAGE` to change them. Krishiv does not clean a table whose files
it does not manage; the tab says so.

## Give access

Access is only ever granted. There are no rules that deny it. A grant gives a person, team or service principal one
verb on one object and on everything inside it. The [access model](../reference/identity/access.md) lists the verbs
and roles.

To let someone read a table, they need two things:

1. `USE` on the table's catalog and schema, so that they can get to it. `USE` on the catalog covers its schemas.
2. `READ` on the table. `READ` on the schema or the catalog covers every table in it.

You can grant on an object if you have `MANAGE` on it. Open its **Access** tab, or select **Share** for the same choices
in a dialog. Both offer levels, such as **Can view** and **Can edit**, and an end date, after which the access is gone.
**What each level allows** explains the levels of the object that is open.

The **Access** tab lists:

- **People with access**: who has access to this object itself, their level and its end. Someone whose verbs match no
  level is shown as **Custom**, with the verbs.
- **Access from elsewhere**: who has access through something above the object, or through a role in the workspace, and
  where it comes from. Change it there.

**Permissions one by one** opens the list of single grants, where you can give or take one verb. Without `MANAGE` you
can read the tab but change nothing.

Computes, jobs, volumes, connections, external databases and tags have the same tab. Secrets have none in this release,
because the secrets page is not served yet. The Access tab is not on dashboards, alerts, notebooks, saved queries,
pipelines, apps and deployments: one of them cannot be shared by itself yet.

> **Draft.** The `platformd` binary does not serve grants on catalogs, schemas, tables and volumes yet, only on the
> workspace itself.

Workspace admins also have the **Access** page:

- **People**: who is in the workspace, people and agents, and their role. You can find somebody by name or address, add
  people, and remove them.
- **Groups**: the groups of your organization that have access here, and their role.
- **Who can reach what**: choose an object to see who holds which verb on it, and whether it comes from the object
  itself, from something above it or from a role. You can also check one person, one action and one object: the answer
  names the grant that allows it, or what is missing. Asking about someone else is recorded in the audit log.

Choose a name to open that person's page: what they can reach and why, what they did in this workspace, and the groups
they get access from.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/access-dark.png">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/catalog/access-light.png" alt="The Access page on its People tab. Each row has a role to choose: Viewer, Operator, Admin, or member without a role. One service principal is listed, and an organization admin whose role is not changed here.">
</picture>

## Late and unusual loads

Krishiv watches the loads of each managed Iceberg table and records an event when one is late or looks wrong. There is
nothing to set up. The console has no page for these events yet and nothing is sent: read them through the API.

| Event | When it opens | When it closes |
|---|---|---|
| `Late` | No new data for more than 3 times the usual time between loads, and for at least 1 hour | At the next load |
| `Volume drop` | A load that added rows leaves the table with fewer than half of the rows it had before | After the next load that does not drop the count that far |
| `Small load` | A load appends less than a tenth of the rows that a load usually appends | After the next load of a normal size |

"Usual" is the median of the table's last loads, 20 at most. The rules start after five loads, and their limits cannot
be changed.

Commits that are close together count as one load. An append, an overwrite and a delete count; compaction, a rollback
and a commit on a branch do not. The counts come from the table's metadata, and no data file is read. A table with
delete files can have a row count that is not known until it is compacted. The rules that need the count then wait.

`GET /api/v1/w/{ws}/alert-events` lists the events of the workspace, newest first. `?state=open` keeps the open ones,
and `?rule=` with a table's or an alert's id keeps those of that one. Every member of the workspace can call it, but the
name of the table shows only to those who may see the table. The numbers of an event need `READ` on the table, and do
not show to someone whom a row filter or a column mask on the table applies to. A closed event is kept for 30 days. The
list also has the [events of alerts](dashboards-and-alerts.md#events).

To stop the rules for one table, call `PUT /api/v1/w/{ws}/tables/{id}/stats/mute`. You need to own the table or have
`MANAGE` on it. This closes the table's open events. `DELETE` on the same address turns the rules on again, from the
next load.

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

A volume holds files next to your tables. **Files** lists the volumes you may read, and last **My files**, your
own volume. The menu "…" on a volume's page shows who can open it, and its page in the catalog. Reading needs `READ` on the
volume, and changing files needs `WRITE`. An install without storage for volumes has no files to show.

To create a volume, choose **New volume** on the **Files** tab, give it a name and choose its schema. You need
`CREATE VOLUME` on the schema, or to be a workspace admin, and you become the volume's owner. The API,
`POST /api/v1/w/{ws}/schemas/{sch}/volumes`, also takes a `comment` and `"versions": true`, which keeps earlier versions
of its files.

### Find a file and copy its path

A folder with 10 entries or more has a filter, **Name starts with**. Upper and lower case count as different letters.

**Copy path** in a file's menu, and the copy button in an open folder, copy the path in the form a job or query uses:
`/Volumes/<catalog>/<schema>/<volume>/<path>`. If the name of the catalog, schema or volume contains a `/`, there is no
such path.

### Upload and download

Choose **Upload**, or drop files on the page. They go to the folder that is open.

- At most 100 files at once, and 5 GB for each file.
- Folders cannot be dropped. Open the folder in the console and drop the files in it.
- The console must be open at its `https` address.
- **Stop** ends an upload. Nothing is kept of a file that was stopped or failed. After a failure, choose
  **Upload again**.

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

Once a day, old versions are removed: a version goes when it is not among the newest 30 of its file, or was replaced
more than 30 days ago. Renaming or moving a file does not count as replacing it. The present version of a file is never removed. The last version of a deleted file is kept for 30 days.

On an object store that keeps versions, files written to the store directly are recorded as versions too.

### Access to one folder

A grant can cover one folder of a volume. It reaches the files under that folder only, and with `WRITE` it also lets
you upload there. A list above the folder shows the granted folders alone. Someone who holds only folder grants
reaches the files through the volume's id in the API: the volume is not listed for them yet.
