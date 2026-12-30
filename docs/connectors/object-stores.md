---
description: "Read and write Amazon S3, Google Cloud Storage, Azure Blob Storage, Hugging Face and HTTP locations: URLs, credentials and options."
---

# Object stores

**Source: yes. Sink: yes** for S3, GCS and Azure; **source only** for `hf://` and `http(s)://`. Batch only. **Artifacts:** the Python wheel, the
Docker image and the `krishiv` release binary (the `cloud` feature; without it these URLs fail with `KRISHIV_UNSUPPORTED_FEATURE`; the 0.2.0 wheels
did not have it; 0.3 does).

| Scheme | Store | Read | Write |
|---|---|---|---|
| `s3://`, `s3a://` | Amazon S3 and S3-compatible stores (MinIO, LocalStack, Ceph) | yes | yes |
| `gs://` | Google Cloud Storage | yes | yes |
| `az://`, `abfs://`, `abfss://` | Azure Blob Storage | yes | yes |
| `hf://` | Hugging Face datasets | yes, one named file | no |
| `http://`, `https://` | a web server (range requests) | limited, see below | no |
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

A Krishiv extension, not in Spark: `hf://datasets/<org>/<name>[@revision]/<path>` reads one named file through the
Hugging Face `resolve` endpoint (`main` unless you write `@revision`).

```python
spark.read.parquet("hf://datasets/cornell-movie-review-data/rotten_tomatoes/train.parquet").show()
```

| Option | Meaning |
|---|---|
| `fs.hf.token` (or the `HF_TOKEN` environment variable) | access token, sent as a bearer header; needed for private datasets. `HF_TOKEN` is used only for the default host: with `fs.hf.endpoint` set, only a per-read `fs.hf.token` is sent |
| `fs.hf.endpoint` | host to use instead of `https://huggingface.co` |

Name the file: a directory, a glob and Hugging Face's generated Parquet branch (`@~parquet/...`) are not supported yet.

### `http://` and `https://`

Spark has no working `http://` or `https://` file system. When Krishiv has to infer the schema of such a location, it
refuses it with `FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM`, the error Spark gives. A read that gives its own schema is not
refused by that check and goes to the HTTP object store, which needs a server that supports range requests; do not rely on
it. On the server, `http://` and `https://` locations also need an entry in `allowedPrefixes`.
Download the file, or use an object store or `hf://`.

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
