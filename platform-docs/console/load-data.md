---
description: "Make a table from a file or add its rows to one, connect to PostgreSQL databases outside the platform, and set up access to files in your own S3 buckets: what each needs, and what to do when a load stops."
---

# Load data

## Load a file into a table

> **Draft.** The console's **Load data** page is written, but the `platformd` binary does not serve the load
> behind it yet, and nothing yet lets you create a volume to hold the file. Until then the console does not offer the
> page.

**Load data** takes one CSV, JSON or Parquet file from a volume and makes a table of it. You choose the file, and then
check its rows and load it on one page. To add the rows to a table that exists, see [Appends](#appends).

There are two ways to start:

- Choose **+ New**, then **Load data**.
- In a volume, choose **Load into a table** next to a file. Files whose names end in `.csv`, `.tsv`, `.tab`, `.json`,
  `.jsonl`, `.ndjson`, `.parquet` or `.pq` have it.

### What you need

- **`READ`** on the volume. To upload the file from this page, `WRITE` on it too.
- **`CREATE TABLE`** on the schema the table goes in.
- **`USE`** on the catalogs and schemas of both.
- **The workspace role `operator` or `admin`.** Everybody else only reads, whatever their grants are.
- **A compute that you may use, and that can write.** Its engine is 0.4.0 or later, and it was restarted after the
  platform was upgraded. A compute on the `docker` backend cannot load a table.

The [access model](../reference/identity/access.md#what-a-statement-may-do) explains roles, verbs and grants.

### 1. Choose the file

Type the volume's full name, for example `main.raw.landing`. Then do one of these:

- **Upload a file.** It goes to the volume's root under its own name, and can be up to 5 GB. If the root already has a
  file of that name, the upload is refused: rename your file, or use the one that is there. The console must be open at
  its `https` address.
- Under **Or a file already in the volume**, type the path of a file, for example `incoming/orders.csv`, and choose
  **Use this file**.

The console then reads the file's first 1,000 rows at once, on the compute chosen at the top of the console. So choose
the compute first. If it is stopped, the read starts it, and it is billed while it runs.

**Load into a table** in a volume opens the page with that file already chosen. Nothing is read until you choose **Read
the first 1,000 rows**.

### 2. Check the data

**Preview** shows up to 50 of the rows, with the type of each column under its name. No table is written yet.

The console guesses from the file's name how to read it. If the preview looks wrong, choose **Change columns**, change
the options, and then choose **Read again with these options**:

| Format | Options |
|---|---|
| CSV | **Separator**: comma, semicolon, tab or pipe. **Encoding**: UTF-8, ISO-8859-1 or UTF-16. Whether the first row holds the column names |
| JSON | One object on each line, or **One JSON document over many lines** |
| Parquet | None |

If the read fails, the console shows why. Correct the cause and read the file again.

**Change columns** also lets you choose another type for a column. Choose **Done** when the preview is right.

For a column of text, the console proposes another type when at least 95% of the values that are not empty fit it. Some
columns that look like numbers stay text, because a number would lose part of what is written: codes with leading
zeros, values with a leading `+`, and numbers with more digits than a `double` keeps.

Also check these:

- **Decimals are rounded.** A number with more decimal places than its column's type keeps is rounded, also in rows
  past the first 1,000.
- **Some columns are left out.** Binary columns and nested ones (structs, arrays and maps) cannot be loaded. The
  console names them.

#### Values that do not fit

If some of the rows read do not fit a column's type, the console shows an example and asks what to do:

| Choice | What happens |
|---|---|
| **Keep the column *type*; those *n* become empty** (for one value: **that one becomes empty**) | Values that do not fit become empty (`NULL`), in the whole file |
| **Make the column text** | Every value is kept as it is written |
| **Stop; I will fix the file** | Nothing is loaded. Upload the corrected file and read it again |

The types are checked against the rows that were read, and the whole file only when it is loaded. If a value further
down does not fit a column whose type you did not choose to keep, the load stops.

### 3. Load

Under **Where it goes**, check the catalog, schema and table, which the console fills in from the volume and the file's
name. Keep **Create a new table**. **Before you start** sums up the load: the file, the table, how many columns are
loaded, and the compute it runs on. Then choose **Create the table**.

When the load is done, **After the load** offers what usually comes next: **Query the table**, **Open the table**,
**Give access** and **Load another file**.

A table that has the name already is not replaced. Choose another name, or [add the rows to it](#appends).

The load takes the file as it was when you read it. If someone changes the file in between, nothing is loaded. Choose
**Read the file again** and check its columns.

### When a load does not finish

- **The load failed.** The console shows the reason. No new table is left behind. Correct the cause, and load the file
  again.
- **"It is not known whether the rows reached"** the table. The console lost the answer, and the load may have worked.
  Open the table and look at its [**History**](catalog.md#browse) before you do anything else, because a second load
  could add the rows twice. If the rows are not there, choose **Start over**.

## Appends

> **Draft.** Adding a file's rows to a table is part of **Load data**, and waits for the same two things.

To add a file's rows to a table that exists, go through the same steps. Under **Where it goes**, name the table and
choose **Add the rows to an existing table**. Then choose **Add the rows**. You need `WRITE` on the table.
`CREATE TABLE` on its schema is not needed.

- **Columns are matched by name**, not by their order in the file.
- **Rows are only added.** The rows in the table stay as they are. The page cannot replace a table's rows.
- **Loading the same file twice adds its rows twice.** The table's **History** shows each commit, so look there if you
  are not sure whether a file is in.

## Connections

> **Draft.** The API lists, creates, changes and deletes connections, but a connection needs a secret with the
> password, and nothing yet lets you create a secret, in the console or through the API. Nothing connects to the
> database yet either: a connection cannot be tested, and a database cannot be registered in the catalog with it. Until
> then the console offers no new connection.

A connection says how Krishiv signs in to one PostgreSQL database outside the platform: where the server is, which
database, which user, and which secret holds the password. It belongs to a workspace. A connection is for reading; it
never writes to the database.

**Catalog** lists the connections that you may use under **Connections**. Open one to see its host and database. People
who manage it also see the user and the read limits.

### What you need

- **`CREATE CONNECTION`** on the workspace. Workspace admins can grant it.
- **A secret with the password**, with `READ` on it and `USE` on its catalog and schema. The connection holds the
  secret's name, `catalog.schema.secret`, and never the password.
- **A database user that can only read.** Krishiv does not need more.

### Options

| Option | Default | What it is |
|---|---|---|
| `host` | required | The server's name or IP address, without a scheme, user or port |
| `port` | 5432 | The server's port |
| `database` | required | One database, as PostgreSQL names it |
| `user` | required | The database user |
| `tls` | `verify-full` | How the server's certificate is checked: `verify-full` or `verify-ca`. A connection without TLS is not possible |
| `read.replica_host` | none | A replica to read from in place of `host` |
| `read.max_sessions` | 4 | The most sessions that the workspace opens at once, 1 to 64 |
| `read.statement_timeout_seconds` | 300 | After how many seconds the server ends a statement, at most 86,400 |
| `read.max_estimated_rows` | 10,000,000 | The most rows that a scan may be estimated to read |
| `read.parallel_min_rows` | 1,000,000 | From how many rows a table is read in parts at once |
| `read.parallel_on_primary` | `false` | Whether a table is read in parts from the primary too, and not only from a replica |
| `read.large_scan_hint` | `managers` | Who is told to import a table in place of reading it whole: `managers` or `everyone` |

Create a connection with the API. This is the body of `POST /api/v1/w/{ws}/connections`:

```json
{
  "name": "orders",
  "kind": "postgres",
  "secret_ref": "main.ops.orders_password",
  "options": {
    "host": "db.example.com",
    "database": "orders",
    "user": "krishiv_reader",
    "read.max_sessions": 8
  }
}
```

### Who can do what

The person who creates a connection owns it. An owner, or someone with `MANAGE` on the connection, gives access to it
with the grants routes, `/api/v1/w/{ws}/grants`. The [access model](../reference/identity/access.md) explains verbs and
grants.

| To | You need |
|---|---|
| See the connection with its host, port and database, and use it | `USE` on the connection |
| See and change every option, rename it, delete it | `MANAGE` on the connection |
| Change `host`, `port`, `tls` or `read.replica_host` | `MANAGE`, and `READ` on the secret, because the password is then sent to the new place |
| Name another secret | `MANAGE`, and `READ` on the new secret |

If you do not see a connection that others use, ask its owner for `USE`.

### Change or delete one

`PATCH` changes only what you send. An option sent as `null` goes back to its default.

Deleting a connection is final: it does not go to **Recently deleted**, and its grants go with it. The secret stays. A
connection that a catalog reads through cannot be deleted; the answer names the catalogs that you may see.

When a person leaves, their connections go to the person named to take over their objects.

## Storage credentials and external locations

> **Draft.** The API lists, creates, changes and deletes both. Nothing assumes the role or reads the bucket yet, so a
> wrong role or folder is not noticed when you save it, and no catalog or table uses a location. The console has no page
> for them.

A **storage credential** names an AWS role that reaches files in your own account. It holds the role's ARN, never a key.
An **external location** is one `s3://` folder and the storage credential for it. Both belong to a workspace.

Create the credential first, with `POST /api/v1/w/{ws}/storage-credentials`:

```json
{
  "name": "sales-files",
  "cloud": "aws",
  "identity": { "role_arn": "arn:aws:iam::123456789012:role/krishiv-sales" }
}
```

Then the location, with `POST /api/v1/w/{ws}/external-locations` and the `id` from the first answer as
`credential_id`:

| Field | Default | What it is |
|---|---|---|
| `name` | required | Its name, unique in the workspace |
| `url` | required | The folder: `s3://bucket/folder` |
| `credential_id` | required | The storage credential for the folder |
| `read_only` | `false` | Whether nothing may be written there |

Two locations of a workspace cannot overlap: neither may be the same folder as the other, or inside it. A location in the
bucket of the platform's own managed files is refused too.

| To | You need |
|---|---|
| Create a storage credential | `CREATE STORAGE CREDENTIAL` on the workspace |
| Create an external location | `CREATE EXTERNAL LOCATION` on the storage credential |
| See either one | `USE` on it. The role of a credential is shown only with `MANAGE` |
| Rename or delete either one, or make a location read-only | `MANAGE` on it |
| Change a location's `url` or `credential_id`, or allow writes again | `MANAGE` on the location, and `CREATE EXTERNAL LOCATION` on the storage credential |

A storage credential that a location uses cannot be deleted. A location that a catalog uses cannot be deleted or moved to
another folder, also while the catalog is in **Recently deleted**.
