---
description: "What a one-machine install starts, where its computes run, and what it does not separate or limit."
---

# What an install starts

`install.sh` needs Docker 24 or later with Docker Compose 2. It starts three containers, in the project `krishiv`:

| Container | What it runs |
|---|---|
| `platformd` | The platform: console and API on `127.0.0.1:8470`, health and metrics on `127.0.0.1:8471` |
| `postgres` | The platform's own database |
| `minio` | An object store on `127.0.0.1:8473`. It holds the files of volumes; by default, tables are not in it |

A fourth, `migrate`, runs once before each start and ends. After `bin/krishiv-host backup init` one more, `backup-worker`, runs
as well (see [Backups](#backups)).

## Secrets

The installer makes the passwords of the databases and the object store and keeps them in `secrets/` in the install
folder. The containers run as another user, so the files in it can be read by everyone who can enter the folder: the
folder's mode, `0700`, is what keeps the machine's other users out. Do not open it. A copy or a backup of the install
folder holds the same secrets and needs the same care. `install.sh --reuse` closes the folders again if they were
opened.

## Computes

The setup makes one compute, `default`, and starts it. A compute is a `krishiv server` process **inside the
`platformd` container**: the image carries the Krishiv Data Engine this release was tested with, so nothing else is
downloaded and the install needs no access to the Docker socket. Up to ten computes can run at a time. Their ports and
the listener they read the catalogs over are on the container's loopback and are not published.

The computes stop with the container and start new when it is back, so an upgrade of this install leaves none running
from the release before. This differs where `platformd` runs under systemd with a delegated cgroup: there a compute
outlives a restart of `platformd`. One that was started before the upgrade keeps running and is managed with the
certificate of its own release until it is next started. `platformd` names such computes at its start in one log line
with `"event": "member_trust"`. With the router on they are replaced without a stop; with it off, restart them.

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

A job's `container` task runs only an image the same section lists, by digest, and only with sandboxes configured. The
list is empty by default, which runs none. The image must already be in the container engine of the sandboxes. The entry must match the job's image exactly.

A listed image gets what any sandbox gets: a token of the run's run-as identity in the workspace, with its rights, the
platform's addresses and trust roots, and the workspace's network egress. List only images you trust with those.

```toml
[jobs]
container_images = ["registry.example/etl@sha256:<digest>"]
```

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

And it limits the emails an organization sends through the mail server its admin set:

```toml
[mail]
daily_limit = 50                # the emails of one organization a day, in UTC; 0 sends none (at most 100000)
```

Past the limit nothing is lost: an invitation still gives the admin its link to copy.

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

## The root key

Stored secrets are encrypted under a root key, which `init` makes in the file `/var/lib/krishiv/root.key` in the
`platformd` container (mode `0400`). The database does not hold it. **Back the file up first, apart from the database
backups**: without it no stored secret can be read again, and with both, anyone can read them all.

```sh
cd ~/krishiv
docker compose -p krishiv cp platformd:/var/lib/krishiv/root.key ./root.key
```

Move that copy to where you keep other keys, and delete it here.

When the database was used with a root key and its file is missing or is another one, `platformd` does not start, and
says which key it needs. Put the file back; a new one cannot open the old secrets. A file that others can read, such as
mode `0444`, is refused too, and so is one that its group can write, such as mode `0660`. `platformd` checks the mode
and not an access-control list (ACL), so set no ACL on the file.

On Kubernetes, a volume that was restored from a backup or moved to another storage class can come back with other
modes. When `platformd` refuses the root key for its mode, mount the volume in a one-off pod that runs as the file's
owner, and run `chmod 0400 /var/lib/krishiv/root.key`. The directory `/var/lib/krishiv/authority` needs mode `0700`
and the files in it `0600`.

An install from before the root key has no file yet and starts without one. Make it with
`./krishiv admin root-key add /var/lib/krishiv/root.key`, then restart `platformd`.

To replace the root key:

1. Make the new file: `./krishiv admin root-key add /var/lib/krishiv/root-2.key`, and back it up.
2. In `compose.yml`, set `KRISHIV_ROOT_KEY_FILE` to the new file and add `KRISHIV_ROOT_KEY_FILES_OLD` with the old one
   (several are separated by `:`). Then run `./krishiv start`, which restarts `platformd` with them.
3. Within about an hour the log says `root_key_done` for the old key. Read only a line logged after the last
   `platformd` restart. If you run more than one `platformd`, first check that every one of them has restarted with the
   new file: one that still has the old file as its current key can write under it. Remove `KRISHIV_ROOT_KEY_FILES_OLD`
   and run `./krishiv start` again. A backup taken before that `root_key_done` line can need the old key, so keep the
   old file for as long as you keep such a backup.

An upgrade replaces `compose.yml`, so set `KRISHIV_ROOT_KEY_FILE` to the new file again after it. Until then `platformd`
does not start, and no secret is lost.

## Backups

A backup holds the platform's own database: accounts, organizations, permissions, saved queries, notebooks, jobs, the
catalog. It does not hold the files of tables and volumes, nor the install's authority folder. Set backups up once, in the install
folder:

```sh
bin/krishiv-host backup init /path/to/krishiv-backup-kit
```

It gives the database role `krishiv_platform_backup` a password, makes the keys, writes the **kit** to the file you name
(which must not exist) and starts the container `backup-worker`, which makes the backups. From then on a backup is made
every day at 02:00 UTC, and the newest seven are kept. An organization's admin changes that in
the console (**Settings → System**; **Last backup** there also shows the commands of a restore) or with
`PUT /api/v1/org/system/backup-schedule`, asks for a backup now with `POST /api/v1/org/system/backups` and lists them
with `GET /api/v1/org/system/backups`. The System page says when backups are not set up, fail or are overdue.

**A lower number of backups to keep takes effect after seven days**, so that someone who gets into the console or the
`platformd` service cannot have your backups deleted at once: until then you can put the number back. A higher number
counts immediately. For the same reason no backup younger than seven days is deleted, except one made before an upgrade,
so more backups than the number are kept when they are made more often than once a day. The worker remembers the change
in its own volume, `krishiv-backup-worker`; when that is new or lost, it deletes nothing for seven days. Only backups
that are in the store and signed with the worker's present keys count towards the number.

This does not protect against someone who takes over the `backup-worker` service itself: its keys sign a backup of any
content, and its store credentials can delete. Nor can the install protect files in its own store from someone who
holds that store's credentials. In the compose install the service `platformd` and the worker use the same credentials
for `minio`, so whoever takes over `platformd` can delete the backups there. For that, use a store of your own, best on
another machine, with credentials that only `backup-worker` has, and with object lock or without the right to delete.

**Move the kit off this machine, and keep it.** Backups are encrypted, and only the kit opens them: nobody, Krishiv
included, can open a backup whose kit is lost. Whoever holds the kit and a backup can read everything in it, and the
kit also holds the install's authority folder. `backup init` cannot check that you moved it.

| Command | What it does |
|---|---|
| `bin/krishiv-host backup init <kit>` | Sets backups up. Refuses when they are |
| `bin/krishiv-host backup init --replace <kit>` | Makes new keys for the backups from now on. Keep the old kit for the older ones: the worker no longer deletes those, so delete their folders yourself when you no longer need them |
| `bin/krishiv-host backup kit <old kit> <new kit>` | Writes a kit with the same keys and the authority folder as it is now |

**The first store protects against a mistake or a bad upgrade, not against losing this machine**, since the backups are
in the install's own object store, `minio`. To send them elsewhere, name a store in the settings file (`platformd.toml`,
see [Computes](#computes) for how it is mounted):

```toml
[backup]
install_is_same_machine = true      # false when the install's object store is on another machine

[backup.targets.offsite]            # the name to choose; lower-case letters, digits and `-`
url = "https://s3.eu-central-1.amazonaws.com"
bucket = "my-krishiv-backups"       # it must exist
region = "eu-central-1"
credentials_file = "/run/secrets/offsite"   # {"access_key_id": "…", "secret_access_key": "…"}
same_machine = false                # whether losing this machine loses the store as well
```

The `url` must be `https://`, unless `same_machine` is `true`.

Mount the file into both the `platformd` and the `backup-worker` container and set `KRISHIV_PLATFORMD_CONFIG` in both.

If you run `platformd` without the compose file, `platformd backup init` prints the worker's key (the first line) and the
kit (the rest). Run `umask 077` before you write either to a file, so that only your user can read it.
`KRISHIV_BACKUP_KEY_FILE` names the file with the worker's key. `KRISHIV_BACKUP_STATE_DIR` names a folder that stays
across restarts, that the worker can write and that the `platformd` service cannot.
Mount the credentials file into `backup-worker` alone. Backups lie under `_krishiv_backups/` in the bucket.

[Restore a backup](../operations/backup-and-restore.md) says how to try a backup and how to put one back.

An upgrade and a backup exclude each other: `platformd migrate` stops with a message that names a backup that runs.

`backup init` also adds the database role `krishiv_platform_backup` to an install that was made before backups. When you
run your own Postgres, a database admin runs what `platformd backup role-sql` prints, and gives the role `LOGIN` and a
password.

The role `krishiv_platform_backup` can read every organization's rows and write none. It is a member of Postgres's
`pg_read_all_data`, which covers every database of the server and the password hashes of its roles, so do not put other
data on the platform's Postgres server. Guard the file `secrets/database_backup_url` like the owner's: whoever reads it
can read all of that. Two installs on one server share the role, and its password.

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

### The files of shared results

The rows of a [shared result](../console/sql.md#share-a-result) are files in a volume of the workspace that is not shown
and that nobody can be given a right on. In the `sts` mode `platformd` reads and writes them with keys that reach the
folder of one share only. **In the `static` mode, and for a root in a folder, there are no such keys**: `platformd` alone
keeps the shares apart, and whoever holds the store's own key, or can read the folder, can read the rows of every share.
Switch `results.sharing_enabled` off in a workspace where that is not acceptable.

When a share ends its files are deleted. A bucket that keeps old versions of objects keeps those until its own rules
remove them.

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

## Managed tables in an object store

`KRISHIV_STORAGE_ROOT` names where managed tables are kept. It is a folder of the machine
(`file:///var/lib/krishiv/lake/`, as this form sets it) or a place in the object store:

```text
KRISHIV_STORAGE_ROOT=s3://<bucket>/<prefix>/
```

- The bucket must be the one `KRISHIV_OBJECT_STORE_BUCKET` names, and the `KRISHIV_OBJECT_STORE_*` settings give its
  address and keys. `platformd` does not start with another bucket, or without those settings.
- The prefix may be left out. It is made of letters, digits, `.`, `_`, `-` and `/`, and cannot be `o` or start with
  `o/`, where the files of volumes are, or be `_krishiv_backups` or start with `_krishiv_backups/`, where backups are.
- With `KRISHIV_OBJECT_STORE_KEY_MODE=sts`, each commit writes under a key cut for its one table. Commits are refused
  until the store's STS has answered; the log word is `table_keys_not_ready`, and the system health shows storage as
  failing. With `KRISHIV_OBJECT_STORE_STS_DIALECT=minio` such a key could also overwrite files of that table, because
  MinIO's STS refuses the create-only condition; `platformd` itself never overwrites. The `aws` dialect has not been run
  against AWS yet.
- The key in `KRISHIV_OBJECT_STORE_CREDENTIALS_FILE` needs `s3:ListBucket` on the bucket as well. Without it S3 answers
  `403` for a file that is not there, and the system health shows storage as failing.

Two limits in this version. Computes that `platformd` starts get no catalog of the managed tables while the root is in
an object store, so their SQL does not see those tables. And uploaded files cannot be loaded into tables there. Keep the
folder if you need either.

**Set the root before the first table is made.** Tables keep the place they were made in. `platformd` does not move
them, and a table made under another root can no longer be read or changed through it.

### Keys for a table's files

With the root in an object store and `KRISHIV_OBJECT_STORE_KEY_MODE=sts`, an Iceberg client can read and write the
files of a managed table itself, with a key the catalog gives it. The client sends the header
`X-Iceberg-Access-Delegation: vended-credentials` when it loads the table, and the key is in the answer's `config`.
The key of a load also writes when the caller has `WRITE` on the table. `GET …/tables/{table}/credentials` gives a fresh
key without loading the table again: one that reads, or with the header `X-Krishiv-Access: write`, which needs `WRITE`,
one that writes too.

- **A key works for at most 15 minutes, and until then nothing ends it.** When a right is taken away no new key is
  given, but one that is already out works until it expires.
- **A key opens the folder of one table.** That includes its metadata and the files of its older snapshots, so a holder
  of `READ` can read rows that were deleted since, while those files are kept.
- **A write key adds files and cannot delete any.** With `KRISHIV_OBJECT_STORE_STS_DIALECT=minio` it can also overwrite
  files of that table, its metadata included, because MinIO's STS refuses the create-only condition. Give `WRITE` there
  only to those you trust with the whole table.
- **A caller that a tag policy applies to gets no key for the table.** Its files hold every row and value, so a load of
  the table, with or without the header, and `credentials` answer `403 KRISHIV_POLICY_REQUIRES_ENGINE`.
- **The store needs an address that clients reach.** Without one no keys are offered, a table load answers without them,
  and `platformd` writes `table_keys_unavailable` to its log when it starts. The same holds, without the log line, in the
  `static` mode and for a root in a folder.
- A store that does not answer gives `503 KRISHIV_STORAGE_KEYS_UNAVAILABLE`, and too many keys in a short time give
  `429` with `Retry-After`.

Each key that is given is recorded in the table `vended_keys`. A key that is refused, and one over the limit, is written
to the audit log as a refused `table.read` with the privilege that was asked for: `WRITE` for a key that writes. A `503`
is only in `platformd`'s log.

## What this form does not do

- **For production, use an external managed Postgres.** The `postgres` container is the publisher's official image as
  it ships, for trying the platform on one machine. With a managed Postgres, its security updates, backups and failover
  are the provider's work. The 0.1 installer does not set up an external database yet: until it does, use this form
  for trials, not for data you cannot lose. Each release's notes list the known issues in the third-party images it
  names.

- **Backups are off until you set them up**, and at first they go to the install's own object store, on the same
  machine: see [Backups](#backups).

- **Computes are not separated from the platform.** They run as the same operating system user as `platformd`, in the
  same container. A process of that user can read `platformd`'s keys and the files of every other compute. Run only
  the engine's own SQL on this form. Its image has no Python, so a compute runs no Python functions from users, and
  the computes' Spark Connect ports are not published.
- **Drivers cannot reach a compute in 0.1.** The computes' ports are not published, so Spark Connect clients such as
  PySpark cannot connect from outside the container, and the console shows no address. Run SQL through the platform.
- **A compute's size is not enforced.** CPU and memory limits of a size need a form with control groups. Here each
  compute plans its queries within 80% of its size's memory and spills beyond that, but nothing stops the process from
  using more. Where the machine or the container has less memory than that, the compute uses 80% of what there is.
  Computes also add up: two that run at once can together need more than the machine has, and the system then ends one
  of the processes. Run only as many as fit. A memory limit on the `platformd` service keeps that inside its container.
- **Computes stop with `platformd`.** A restart of the container ends every compute and its running queries.
