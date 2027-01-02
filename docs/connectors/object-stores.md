---
description: "Read and write Amazon S3, Google Cloud Storage, Azure Blob Storage, Hugging Face and HTTP locations: URLs, credentials and options."
---

# Object stores

**Source: yes. Sink: yes** for S3, GCS, Azure and `hf://`; **source only** for `http(s)://`. Batch only. **Artifacts:** the Python wheel, the
Docker image and the `krishiv` release binary (the `cloud` feature; without it these URLs fail with `KRISHIV_UNSUPPORTED_FEATURE`; the 0.2.0 wheels
did not have it; 0.3 does).

| Scheme | Store | Read | Write |
|---|---|---|---|
| `s3://`, `s3a://` | Amazon S3 and S3-compatible stores (MinIO, LocalStack, Ceph) | yes | yes |
| `gs://` | Google Cloud Storage | yes | yes |
| `az://`, `abfs://`, `abfss://` | Azure Blob Storage | yes | yes |
| `hf://` | Hugging Face datasets | yes: files, directories and globs | directory writes, with a token |
| `http://`, `https://` | a web server (range requests) | limited, see below | no |
| `hdfs://` | HDFS, in builds with the `hdfs` feature; not on a server, see below | yes | yes |
| `file://` or a plain path | local disk | yes | yes |

<!-- no-run: needs object-store credentials for s3://my-bucket -->
```python
import krishiv

spark = krishiv.session()
spark.conf.set("fs.s3a.endpoint.region", "eu-west-1")
df = spark.read.parquet("s3://my-bucket/events/")
df.write.mode("overwrite").parquet("s3://my-bucket/summary/")
```

## Credentials and options

Set the options on the session with `spark.conf.set`, or for one read or write with `.option(key, value)`. A per-read
option overrides the session value, and two reads of one bucket with different credentials never share a connection.
Keys match without regard to case. An option value is never printed: errors and `EXPLAIN` name the key only.

When an option is not set, Krishiv falls back to the standard environment variables of each cloud (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_STORAGE_ACCOUNT_NAME`, and so on).

### Amazon S3 and S3-compatible stores

| Option | Meaning |
|---|---|
| `fs.s3a.access.key`, `fs.s3a.secret.key` | access key id and secret |
| `fs.s3a.session.token` | session token, for temporary credentials |
| `fs.s3a.endpoint.region` (or `fs.s3a.region`) | region; the default is `us-east-1` |
| `fs.s3a.endpoint` | endpoint URL for MinIO, LocalStack, Ceph and similar; `http://` is allowed |
| `fs.s3a.path.style.access` | `true` forces `https://host/bucket/key` requests; already the default for `http://` and `localhost` endpoints |

### Google Cloud Storage

| Option | Meaning |
|---|---|
| `fs.gs.auth.service.account.json.keyfile` | path to a service-account JSON file |
| `fs.gs.auth.service.account.json` | the service-account JSON itself |
| `fs.gs.storage.root.url` (or `fs.gs.endpoint`) | endpoint URL for an emulator |

### Azure Blob Storage

| Option | Meaning |
|---|---|
| `fs.azure.account.key.<account>.dfs.core.windows.net` | storage account key (the `.blob.` form works too) |
| `fs.azure.sas.<container>.<account>.dfs.core.windows.net` | shared access signature for one container |
| `fs.azure.account.name` | account name, when the URL is `az://container/path` and does not carry it |
| `fs.azure.endpoint` | endpoint URL for Azurite (`http://127.0.0.1:10000/<account>`) |

### Hugging Face datasets (`hf://`)

A Krishiv extension, not in Spark: `hf://datasets/<org>/<name>[@revision]/<path>` reads files of a dataset: one
file, a directory or a glob (`main` unless you write `@revision`). `@~parquet` is the Parquet branch Hugging Face
generates for a dataset (`refs/convert/parquet`). Files are read through the `resolve` endpoint and listed through the
Hub's tree API. A directory or glob read takes the commit the revision points to when it lists, and reads every
file at that commit.

A directory read includes every file that is not hidden, the dataset's `README.md` too: use a glob (`*.parquet`) or
a data folder. Without a token the Hub answers the same for a dataset that does not exist and for a private one, so
listing either reports an authentication error.

```python
spark.read.parquet("hf://datasets/cornell-movie-review-data/rotten_tomatoes/train.parquet").show()
```

| Option | Meaning |
|---|---|
| `fs.hf.token` (or the `HF_TOKEN` environment variable) | access token, sent as a bearer header; needed for private datasets. `HF_TOKEN` is used only for the default host: with `fs.hf.endpoint` set, only a per-read `fs.hf.token` is sent |
| `fs.hf.endpoint` | host to use instead of `https://huggingface.co` |

```python
spark.read.parquet("hf://datasets/cornell-movie-review-data/rotten_tomatoes@~parquet/default/train/*.parquet").show()
```

#### Writing

A write to a directory of a dataset (`df.write...` to an `hf://` path) is **one commit** on the branch:

<!-- no-run: needs a Hugging Face token and a dataset you may write to -->
```python
df.write.mode("append").option("fs.hf.token", token).parquet("hf://datasets/<org>/<name>/data")
```

- The commit is made when the job has written all its files, with the branch's commit from the start of the job as
  its parent. If the branch moved meanwhile, the write fails; run it again. A failed job commits nothing.
- `overwrite` deletes the old files in the same commit.
- It needs a token that may write to the dataset, and an existing dataset and branch: a commit id or a tag cannot be
  written, and `@~parquet` is read-only.
- Large and binary files are uploaded through Git LFS. Each file is held in memory while it is uploaded (a file over
  1 GiB is refused), and the requests of a write are not retried.
- Tables cannot be located on `hf://`, and writes from distributed executors are not supported.

A glob over directories lists each matched directory on its own. If the branch moves during those listings, one read
can combine files of two commits; name a commit (`@<40-character id>`) to read a fixed state.

The tree API gives no modification times, so listed files carry 1970-01-01: `modifiedBefore` and `modifiedAfter` do not
select `hf://` files by their real age.

### `http://` and `https://`

Spark has no working `http://` or `https://` file system. When Krishiv has to infer the schema of such a location, it
refuses it with `FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM`, the error Spark gives. A read that gives its own schema is not
refused by that check and goes to the HTTP object store, which needs a server that supports range requests; do not rely on
it. On the server, `http://` and `https://` locations also need an entry in `allowedPrefixes`.
Download the file, or use an object store or `hf://`.

### HDFS (`hdfs://`)

`hdfs://namenode:8020/path` or `hdfs://<name service>/path`, without a JVM. No released artifact has it: build the command
line with `cargo install krishiv-cli --features hdfs`, or the `krishiv` crate with the same feature.

**Embedded sessions only.** `krishiv server` refuses `hdfs://`, and so does a session with
`krishiv.io.egress.privateAddresses=deny`: the namenode tells the client which data nodes to connect to, and Krishiv cannot
check those addresses against an egress policy yet. No setting turns this off.

| Option | Meaning |
|---|---|
| `fs.hdfs.conf.dir` | directory with the cluster's `core-site.xml` and `hdfs-site.xml` (a Krishiv option) |
| `fs.hdfs.user` | the HDFS user; the default is your operating-system user (a Krishiv option) |
| `fs.hdfs.kerberos.principal`, `fs.hdfs.kerberos.keytab`, `fs.hdfs.kerberos.cache` | the Kerberos login, see below (Krishiv options) |
| `dfs.*`, `hadoop.*`, `ipc.*`, `fs.permissions.umask-mode` | Hadoop client settings of the session; they win over the files. Keys are case-sensitive, as in Hadoop: spell each one as Hadoop does |

`HADOOP_CONF_DIR`, `HADOOP_HOME` and `HADOOP_USER_NAME` are not read: set the options above. Not supported:
encryption zones, `viewfs://`, and `hdfs:///` without a namenode.

**Kerberos.** Set these on the session; a site file alone does not turn it on:

```text
hadoop.security.authentication  = kerberos
dfs.namenode.kerberos.principal = nn/namenode.example.com@EXAMPLE.COM   (or in hdfs-site.xml)
fs.hdfs.kerberos.principal      = ada@EXAMPLE.COM
fs.hdfs.kerberos.keytab         = /etc/krishiv/ada.keytab               (or a ticket, below)
```

- It uses the Kerberos library of your system (`libgssapi_krb5`), which Krishiv does not ship: package `libgssapi-krb5-2` on Debian
  and Ubuntu, `krb5-libs` on Fedora and Red Hat. Without it the first request fails and says so. The library reads `krb5.conf`.
- Without a keytab, the ticket of `kinit` is used, or the one in `fs.hdfs.kerberos.cache` (such as `FILE:/tmp/krb5cc_1000`).
- The namenode must be named by `dfs.namenode.kerberos.principal`; a pattern in `dfs.namenode.kerberos.principal.pattern` works too, but only
  from the session. With neither, the connection is refused. `_HOST` in the principal is looked up in reverse DNS, so write the host name out where
  you do not trust DNS.
- `fs.hdfs.user` then names a user to impersonate, which the cluster must allow. `HADOOP_PROXY_USER` is refused.
- `hadoop.rpc.protection` and `dfs.data.transfer.protection` choose signing and encryption, as in Hadoop.

## Try it without a cloud account

Run MinIO locally, create a bucket as a directory of its data folder, and point `fs.s3a.endpoint` at it:

```bash
mkdir -p data/my-bucket
docker run --rm -p 127.0.0.1:9000:9000 -v "$PWD/data:/data" quay.io/minio/minio server /data
```

<!-- no-run: needs object-store credentials for s3://my-bucket -->
```python
for key, value in {
    "fs.s3a.endpoint": "http://127.0.0.1:9000",
    "fs.s3a.access.key": "minioadmin",
    "fs.s3a.secret.key": "minioadmin",
}.items():
    spark.conf.set(key, value)
spark.sql("select 1 as id, 'a' as kind").write.parquet("s3://my-bucket/events/")
spark.read.parquet("s3://my-bucket/events/").show()
```

## Stores Krishiv can commit to

Delta commits and streaming checkpoints rely on "create this object only if it does not exist": it decides which of two
writers wins. A store that accepts both creates would lose one writer's data without an error. So before the first Delta
commit to a bucket, and at the start of a streaming query that has a checkpoint, Krishiv creates a small object named
`.create-probe-<id>` twice, expects the second create to be refused, and deletes the object. The credentials need
permission to write there; when they may not delete, the object stays and does no harm.

| Store | Works |
|---|---|
| Amazon S3, MinIO | yes (`If-None-Match: *`) |
| Google Cloud Storage, Azure Storage | yes |
| Other S3-compatible stores | when they refuse the second create: the check decides |
| `http(s)://` | no |

A store that fails the check is refused with
[`KRISHIV_OBJECT_STORE_CREATE_NOT_EXCLUSIVE`](../reference/errors/index.md), and nothing is committed.

## Private addresses

A store on a private network address (for example a MinIO server on `10.x` or `192.168.x`) is refused unless the server allows it: set `krishiv.io.egress.privateAddresses=allow`, or list the networks in `krishiv.io.egress.allowedCidrs`. The refusal names `krishiv.io.egress.allowedCidrs`. See the [configuration reference](../reference/config/index.md).

## On a shared server

In server mode with authentication on, reads and writes by path are confined to the prefixes in
`krishiv.io.objectStore.allowedPrefixes` and `krishiv.io.local.allowedRoots`; see the
[configuration reference](../reference/config/index.md). The file formats and save modes are in [Reading and writing files](../io/index.md).
