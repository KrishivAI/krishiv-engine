---
description: "What a one-machine install starts, where its computes run, and what it does not separate or limit."
---

# What an install starts

`install.sh` needs Docker 24 or later with Docker Compose 2. It starts three containers, in the project `krishiv`:

| Container | What it runs |
|---|---|
| `platformd` | The platform: console and API on `127.0.0.1:8470`, health and metrics on `127.0.0.1:8471` |
| `postgres` | The platform's own database |
| `minio` | An object store on `127.0.0.1:8473`. It holds the files of volumes; tables are not in it |

A fourth, `migrate`, runs once before each start and ends.

## Secrets

The installer makes the passwords of the databases and the object store and keeps them in `secrets/` in the install
folder. The containers run as another user, so the files in it can be read by everyone who can enter the folder: the
folder's mode, `0700`, is what keeps the machine's other users out. Do not open it. A copy or a backup of the install
folder holds the same secrets and needs the same care. `install.sh --reuse` closes the folders again if they were
opened.

## Computes

The setup makes one compute, `default`, and starts it. A compute is a `krishiv server` process **inside the
`platformd` container**: the image carries the Krishiv engine this release was tested with, so nothing else is
downloaded and the install needs no access to the Docker socket. Up to ten computes can run at a time. Their ports and
the listener they read the catalogs over are on the container's loopback and are not published.

At first at most four computes start at once; the start of a further one waits for its turn. The limit moves with how long
starts take: it grows by one while they are fast, up to 32, and is halved when, within ten minutes, two computes that started beside others took
longer than 30 seconds. Ten minutes after the last slow start, a limit under four is four again. These values, how many starts may
wait, and for how long, are set in a settings file, `platformd.toml`. The install has none, so it uses the defaults. To change one, mount
a file into the `platformd` container, set `KRISHIV_PLATFORMD_CONFIG` to its path there and restart the container:

```toml
[admission]
start_slots_min = 1           # the limit on starts at once never goes below it
start_slots_initial = 4       # the limit of a new install, and after a slow spell
start_slots_max = 32          # the limit never goes above it (at most 1000)
start_latency_target_s = { single = 30 }  # a start that takes longer is slow, in seconds (1 to 3600)
queue_max = 256               # starts that wait, in the whole install
queue_max_per_org = 128       # the same, in one organization; not set by default
queue_max_per_workspace = 32  # the same, in one workspace
queue_max_wait_s = 300        # how long an explicit or scheduled start waits for its turn, in seconds (1 to 3600)
queue_park_s = 60             # how long a client that connected keeps its place after its call timed out (0 to 3600)
```

`queue_max_wait_s` bounds only a start asked explicitly (`:start`) or by a schedule. A start for a statement waits at
most 5 minutes (the window in which the statement may still be submitted), and a start for a router wake waits at most
100 seconds less the start's expected time, and never less than 30 seconds; its entry then keeps its place for
100 seconds plus `queue_park_s`.

A restart or a resize holds its turn until the old server has finished its queries and the new one runs, so a few long
drains can keep other starts waiting.

The same file sets how long the logs of the jobs' runs are kept:

```toml
[jobs]
log_retention_days = 30       # the days a run's logs are kept after it ended (1 to 3650)
```

Older logs are deleted within about an hour; the run itself stays in the job's history. The logs of an organization with
a legal hold stay while the hold does.

The same file can limit how fast the API is called. The limits are off by default:

```toml
[limits]
enabled = true                  # false by default: no request is counted
principal_per_minute = 600      # the points a person or a service principal gets back each minute
principal_burst = 60            # the most points they can have at once (at least 5)
organization_per_minute = 3000  # the points of a whole organization each minute; its most at once is a tenth of it
```

A read costs 1 point and most changes cost 5. What a client sees is under
[Request limits](api/index.md#request-limits).

Every key is optional. `platformd` does not start with a file it cannot read, a key it does not know or a value out of
range, and its log says which.

Tables and the sample data are in the Docker volume `krishiv_krishiv-platformd`, under `lake/`.

Each process of a compute keeps its output in two files of 16 MiB that take turns, under `computes/` in the same
volume, so its logs never take more than about 32 MiB. The oldest lines go first; the files go when the process is
replaced or the compute is deleted.

## Signing in

- **One person per install.** 0.1 has no way to invite or remove people. The recovery below adds an account for the same
  person.
- **Setup and every sign-in need a browser with passkeys**, on `http://localhost:8470` (not `127.0.0.1`). 0.1 takes no
  one-time codes from an authenticator app and no recovery codes: a lost passkey is replaced on the machine.

### A lost passkey

Whoever can run Docker on the machine can make one more organization admin, with a new passkey:

```sh
cd ~/krishiv    # the install folder
./krishiv admin init --recover
```

It prints a link that works once, and until when. Open it in a browser with passkeys, type
your name, a new password and an email address that is not in this install yet (the lost account keeps its own), and add
a passkey on the next page. If you close that page before the passkey is added, sign in at `http://localhost:8470` with
the new address and password within 24 hours, and the console asks for it again. The new account is admin of the
organization and of the workspace `default`.

**The old account stays, and 0.1 cannot remove it.** Someone who has its passkey can still sign in, without the
password. If the passkey was stolen and not just lost, stop the install (`./krishiv stop`).

## Storage keys from AWS STS

With `KRISHIV_OBJECT_STORE_KEY_MODE=sts` and the `aws` dialect, each upload or download URL is signed with a key cut
from the role in `KRISHIV_OBJECT_STORE_STS_ROLE_ARN`. A cut narrows that role to one place, and can never add to it, so
the role itself must allow all of these:

| Actions | Resource |
|---|---|
| `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload`, `s3:ListMultipartUploadParts` | `arn:aws:s3:::<bucket>/*` |
| `s3:ListBucket` | `arn:aws:s3:::<bucket>` |

The server must also be able to take the role: its own key's user needs `sts:AssumeRole` on the role, and the role's
trust policy must admit that user. Without both, every upload and download answers
`503 KRISHIV_STORAGE_KEYS_NOT_READY`. Only roles of the `aws` partition are accepted, not those of `aws-cn` or
`aws-us-gov`.

Without `s3:ListMultipartUploadParts`, resuming an upload fails with `403`. The `aws` dialect has not been run against
AWS.

### Keys for a volume's files

In the `sts` mode a program can ask for a storage key of its own, to read or write a volume's files with an S3 client:
`POST /api/v1/w/{ws}/volumes/{vol}:credentials` with a `prefix` (a folder ending in `/`, one file, or empty for the
whole volume) and a `mode`. `read` needs `READ` on the volume; `write_files` and `delete_files` need `WRITE`. In the
`static` mode the answer is `409 KRISHIV_STORAGE_KEYS_UNAVAILABLE`.

- **A key works for at most 15 minutes, and taking a right away does not end it.** From then on no new key is given,
  but one that is already out works until it expires.
- **A key has no limit on bytes.** A schema over its quota gets no `write_files` key, but a key given before can go past
  the quota.
- **Files written or deleted with a key are not in the platform's own list.** The list of files, their versions and
  the quota know only files that came through the platform. A key that writes over an existing file replaces its bytes
  and keeps no version of them.
- **A file uploaded a moment ago can be missing.** Until the server has moved it to its path, a key does not reach it.
  Read it through the platform, or wait.
- A key never reaches the volume's `.staging/` and `.versions/` folders. A listing of the whole volume still shows
  their entries: ids in place of file names, sizes, times and `ETag`s. Where the store does not encrypt with a KMS key,
  as MinIO by default, an `ETag` is computed from the file's bytes, so the holder of a `read` key for the whole volume
  can test whether a file they already have is in someone else's upload or among the kept versions.
- **A `read` key for one file also lists the files whose paths begin with that file's path.** A key for `reports` shows
  the names, sizes, times and `ETag`s of the files under `reports-secret/`, but cannot read them. Do not hand on a key
  for one file where the names of the others are a secret.
- **On MinIO a path with `*`, `?` or `${` in it gets no key, and no download URL.** MinIO reads them as a pattern, so a
  key for such a path would open others. The answers are `403 KRISHIV_STORAGE_KEY_REFUSED` and
  `409 KRISHIV_FILE_URL_UNAVAILABLE`. Ask for the folder above, or move the files.

A key that is refused is written to the audit log; each key that is given is recorded in the table `vended_keys`.

## What this form does not do

- **For production, use an external managed Postgres.** The `postgres` container is the publisher's official image as
  it ships, for trying the platform on one machine. With a managed Postgres, its security updates, backups and failover
  are the provider's work. The 0.1 installer does not set up an external database yet: until it does, use this form
  for trials, not for data you cannot lose. Each release's notes list the known issues in the third-party images it
  names.

- **Computes are not separated from the platform.** They run as the same operating system user as `platformd`, in the
  same container. A process of that user can read `platformd`'s keys and the files of every other compute. Run only
  the engine's own SQL on this form, as 0.1 does: it has no Python functions from users.
- **Drivers cannot reach a compute in 0.1.** The computes' ports are not published, so Spark Connect clients such as
  PySpark cannot connect from outside the container, and the console shows no address. Run SQL through the platform.
- **A compute's size is not enforced.** CPU and memory limits of a size need a form with control groups. Here each
  compute plans its queries within 80% of its size's memory and spills beyond that, but nothing stops the process from
  using more. Where the machine or the container has less memory than that, the compute uses 80% of what there is.
  Computes also add up: two that run at once can together need more than the machine has, and the system then ends one
  of the processes. Run only as many as fit. A memory limit on the `platformd` service keeps that inside its container.
- **Computes stop with `platformd`.** A restart of the container ends every compute and its running queries.
