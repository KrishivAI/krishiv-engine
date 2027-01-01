---
description: "Moving a one-machine install from 0.1 to 0.2: what to do before, the steps, how to check the result and how to go back."
---

# Upgrading from 0.1

**Draft.** 0.2 is not released, and these steps have not been run on a 0.2 release. They follow the files of the
current development code. They will be tried on a 0.1.0 install before the release.

This page is for the install that `install.sh` makes with Docker Compose, in the folder `~/krishiv` unless you chose
another. The commands below are run in that folder.

**Do not use the installer to upgrade.** `install.sh --reuse` refuses an install of another version. `install.sh
--replace` **deletes the install and its data**.

## Before you start

Do these while 0.1 still runs.

**Copy old audit records if you need them.** After the upgrade, audit records older than 90 days are removed, unless a
legal hold or a longer period set for the organization or workspace keeps them. These commands write every record to
a file:

```sh
docker compose exec -T postgres psql -U krishiv -d krishiv -c '\copy (SELECT * FROM audit_records) TO STDOUT CSV HEADER' > audit_records.csv
docker compose exec -T postgres psql -U krishiv -d krishiv -c '\copy (SELECT * FROM org_audit_records) TO STDOUT CSV HEADER' > org_audit_records.csv
```

The files hold names, addresses of callers and what each did. Keep them as you keep the backup.

**Look for two service principals with the same name.** 0.2 requires a service principal's name to be unique in its
organization, whatever the letter case, and the database migration fails while two share one.

```sh
docker compose exec -T postgres psql -U krishiv -d krishiv -c "SELECT org_id, name_key, count(*) FROM principals WHERE kind = 'service' GROUP BY 1, 2 HAVING count(*) > 1"
```

It should list no rows. If it lists one, rename or delete one of the two first.

**Check your scripts that make teams or service principals.** In 0.2 a new name is 1 to 63 ASCII letters, digits,
`-` and `_`, begins with a letter, and is not a reserved name such as `admin` or `default`. Names already stored keep
working.

**Free port 8473.** The object store now listens on `127.0.0.1:8473`.

## Back up

There is no way to undo the upgrade in place, so take a backup. It needs the platform stopped, and room for a second
copy of its data. `~/krishiv-backup` must not exist yet; move an older backup away first. If the machine will have
no network at that time, pull `debian:stable-slim` before.

```sh
docker compose stop
mkdir -m 700 ~/krishiv-backup
cp -a . ~/krishiv-backup/install
for v in platformd postgres minio; do
  docker run --rm -v "krishiv_krishiv-$v":/data:ro -v ~/krishiv-backup:/backup debian:stable-slim \
    tar -C /data --numeric-owner -czf "/backup/$v.tar.gz" .
done
```

The backup holds the passwords in `secrets/` and all your data. Keep it where only you can read it.
The `.tar.gz` files belong to `root`, so deleting them later needs `sudo`.

## Steps

1. Download `compose.yml` and `SHA256SUMS` of the 0.2 release, and check the file against the sum:

   ```sh
   sha256sum --check --ignore-missing SHA256SUMS
   ```

   If you have `cosign`, check the release signature too.

2. Put the new `compose.yml` in place of the old one. If you edited the old file, for example for a reverse proxy,
   make the same edits in the new one. Behind a reverse proxy, uploads to and downloads from volumes also need the
   settings named at the top of the new file.

3. Stop the platform, migrate the database, and start it:

   ```sh
   docker compose stop platformd
   docker compose up -d --wait postgres
   docker compose run --rm --no-deps -T migrate
   docker compose up -d --wait
   ```

   Computes run inside the `platformd` container, so all of them stop here and are started again by the new version.
   Running queries are lost.

The PostgreSQL image changes as well. The server version and the data volume stay as they are, and no dump is needed.

These steps change `compose.yml` only. The installer's record in `.install.json` and the `krishiv` script in the
folder stay those of 0.1. So `./krishiv status --json` can name version 0.1.0 while the platform does not answer, and a
later `install.sh --reuse` of 0.2 refuses the folder.

### If the migration fails on service principal names

[Go back](#going-back) from the backup, rename or delete one of the two principals in 0.1, and start again from
[Before you start](#before-you-start).

## Check

```sh
docker compose ps
docker compose exec platformd platformd --version
curl -fsS http://127.0.0.1:8471/readyz
```

Then, in the console: sign in as before, check that the `default` compute starts, and run a query on a table you made
before the upgrade. Try a token that a script or a driver uses.

**Confirm your compute limits.** 0.1 stored limits of computes without applying them. They still do not apply until an
admin confirms each one. This lists them:

```sh
docker compose exec platformd platformd upgrade-check
```

To confirm a limit, send a `PATCH` of the compute that names it in `limits`, also with the same value. `null` removes
it.

The same command lists the computes that are set to an engine version this release does not have. They start on this
release's engine, and their page says so: "Set to 0.4, runs 0.5.1: this release has no 0.4". A release has one engine
version, so the only way back to the old one is the backup. Your existing computes keep their engine setting, and a new
compute gets `stable` as before. On an install made with 0.2 or later, a new compute is set to the minor version
of the engine it was made with.

`platform-signer.json` gets a new version. An older `platformd` does not start with it, which is one reason why going
back means restoring the backup.

Workspaces that were deleted and are past their grace period are purged once the new version runs.

## Going back

Restore the backup. **Everything done since the backup is lost.** The second command first reads all three archives to
the end, and only then empties the three data volumes and fills them. If an archive is missing or damaged, it stops with
an error before it changes anything: do not go on to the third step, because the volumes still hold the newer version's
data.

```sh
docker compose stop
```

```sh
docker run --rm -v ~/krishiv-backup:/backup:ro \
  -v krishiv_krishiv-platformd:/data/platformd \
  -v krishiv_krishiv-postgres:/data/postgres \
  -v krishiv_krishiv-minio:/data/minio \
  debian:stable-slim sh -ec '
    for v in platformd postgres minio; do
      tar -tzf /backup/$v.tar.gz >/dev/null
    done
    for v in platformd postgres minio; do
      find /data/$v -mindepth 1 -delete
      tar -C /data/$v --numeric-owner -xzf /backup/$v.tar.gz
    done
    echo restored'
```

If it stops partway, run the same command again, and do not start the platform until it has printed `restored`.

When it has printed `restored`, put the old Compose file back and start:

```sh
cp ~/krishiv-backup/install/compose.yml .
docker compose up -d --wait
```
