---
description: "Restore a Krishiv install from a backup: try it first, put it in place, compare the tables with their files, end the hold, or go back."
---

# Restore a backup

This page puts an install back to a backup. [Install: Backups](../reference/install.md#backups) sets the backups up.

You need three things: the backup's id, the **kit** that `backup init` wrote, and an install of the same minor version
as the one that made the backup, at the same patch version or a later one. The console lists the ids under
**Settings → System → Last backup**, and so does `GET /api/v1/org/system/backups`; the backup's folder in the store,
`_krishiv_backups/<installation id>/<backup id>/`, works in place of the id.

## What a backup brings back

| Comes back | Does not come back |
|---|---|
| Accounts, organizations, groups, roles and grants | Anything that was changed after the backup |
| The catalog: which tables and volumes there are, and each table's version | The files of tables and volumes. Copy that storage yourself |
| Saved queries, notebooks, jobs and their history | The service's settings files and TLS certificates |
| The install's authority, from the kit | Running statements, job runs and computes |

## Try a backup first

Run the commands on this page in the install folder.

```sh
bin/krishiv-host restore <backup id> --kit /path/to/krishiv-backup-kit --dry-run
```

It loads the backup into a new database, checks every part against the signed list and counts the rows of each table.
Then it drops that database. The install's own database stays as it is, except that the backup is listed as tried, and
`platformd` keeps running. The database and the object store are started when they are stopped. Do this now and then: a
backup that was never restored is a hope.

## Restore

```sh
bin/krishiv-host restore <backup id> --kit /path/to/krishiv-backup-kit
```

1. The backup is loaded and checked as in a dry run, while the install keeps running. If anything is wrong, the command
   stops here and the install is as it was.
2. It asks for the name of the install's folder.
3. It stops the install, puts the restored database in the place of the old one, puts the kit's authority in place, and
   compares the tables and volumes with their files.
4. It starts the install, **held**.

When it stops half-way, run the same command again: it goes on from there. `bin/krishiv-host restore --undo` goes back instead.
The old database is not deleted; the command prints its name.

## While the install is held

People sign in, read and query. Until you end the hold, no file of a table or volume is deleted, no schedule fires, and
no sandbox is destroyed because of the restore, so you can look around and still go back. A sandbox that was open at the
time of the backup shows as failed. One that was started after it is not in the restored database, so it is not listed.
Both are destroyed after you end the hold. These things go on:

- finished statements leave the list of recent statements when their results expire;
- a job that somebody starts by hand runs, and writes what it writes. Its timeout holds, and a job that keeps failing is
  paused as always;
- computes that were running are stopped, and one starts again when a statement needs it;
- the grants of the sessions that were open on them are ended, so each session is opened again;
- the engine sessions of suspended agents are ended;
- a request to stop a sandbox from before the restore is accepted, but its operation stays running until you end the
  hold.

**API tokens, agent credentials, compute report tokens and OAuth consents are suspended**, because the backup cannot
know which of them were revoked after it was made. Make new ones; a suspended one never works again. With `--keep-tokens`
they stay, and a token that was revoked after the backup works again.

**Repeat the access changes made since the backup.** A member, role or grant that was removed after it is back, and
nothing can tell you which. The audit log of the old database has them. Look at these before you end the hold:

- **passwords** are those of the time of the backup: change again each one that was changed because it leaked;
- **sign-in providers** and **trust rules** that were removed or changed since are back as they were;
- **network allowlists** and their entries that were removed or changed since are back as they were: remove them again;
- **agent suspensions** and **legal holds** that were set since are gone: set them again;
- **the record of storage keys** that were handed out ends at the backup: keys handed out since are not in it.

### Tables that changed after the backup

A table that was written after the backup has newer files than its restored row. Such a table can be read, as it was at
the backup, but it takes no commits: they are refused with `KRISHIV_TABLE_RECONCILING`. The restore lists these tables.
For each one, decide that the older version is right:

```sh
bin/krishiv-host restore accept <table id>
```

What was written after the backup is then no longer in the table. Its files stay where they are. The decision holds until
the next restore: a later check doesn't ask again for that table.

`bin/krishiv-host restore check-files` makes the comparison again and also lists:

- tables whose metadata file is gone. Restore their folders from your copy of the storage, then run `check-files`
  again before you end the hold: a table that turns out to be newer then waits for `accept` too. Ending the hold does
  not read the files again, so it can't notice a folder you put back after the last check;
- volumes with files that are gone or have another size;
- folders that belong to no table or volume, such as those of a table made after the backup. Nothing deletes them.

With `KRISHIV_STORAGE_ROOT` in an object store, the comparison lists the bucket, so it needs the same
`KRISHIV_OBJECT_STORE_*` settings as `platformd`.

It looks for the metadata file of each table, not for every data file. If a compaction or a cleanup deleted old data files after
the backup, a query of that table can fail with a missing file although the check found nothing.

## End the hold, or go back

Before you end the hold:

1. Make sure that nothing of the install from before the restore still runs, on this machine or on another one. If the
   old machine still exists, turn it off or stop Krishiv and its computes there. On this machine, stop each compute that
   ran pipelines. A compute that was made after the backup is not in the restored database, so look for its process or
   container yourself, for example with `docker ps`. When the hold ends, schedules fire and files are deleted again, and
   an old install that uses the same storage must not write there then.
2. Run `bin/krishiv-host restore check-files` again, and `accept` what it lists. What the old install wrote since the
   last check is found only now: ending the hold does not read the files.

```sh
bin/krishiv-host restore release     # keep the restored install
bin/krishiv-host restore --undo      # go back to the install from before; only while it is held
```

`release` refuses while a table still waits for `accept`. It does not refuse for tables or files that are gone: look at
the list of `check-files` first. After it:

- schedules fire again from the next time on; missed times are not made up;
- dropped tables and volumes get their full time in the trash again before their files are deleted;
- backups made after the restored one stay in the stores, but the restored install does not list them, so it never
  deletes them. Delete their folders yourself when you no longer need them;
- the database from before is still there. Drop it when you no longer need it; it holds everything the install held.

`--undo` keeps the restored database under another name, and what was done in it is not in the install you go back to.
Files written during the hold stay in the storage; nothing deletes them.

Job runs, statements and sample installs that were under way when the backup was made are shown as failed with the
error class `KRISHIV_RESTORED`. Computes that ran are shown as stopped.

## Start the pipelines again

After a restore no pipeline starts a run; each one waits with the reason `writer_unproven`. A run that started after the
backup was made may still be writing its tables, and the restored database does not know of it. A second run beside it can damage
the tables, so Krishiv does not start one until you say that the old ones are gone.

1. Stop everything of the install from before the restore, check the files again and end the hold, in the order of
   [End the hold, or go back](#end-the-hold-or-go-back).
2. If you ended the hold without that, do it now: stop what still runs of the old install.
3. List the pipelines that wait, and start one or all of them:

```sh
bin/krishiv-host restore pipelines
bin/krishiv-host restore start-pipelines <pipeline id> --old-runs-stopped
bin/krishiv-host restore start-pipelines --all --old-runs-stopped
```

`--old-runs-stopped` is your word that nothing of the old install runs any more. **Krishiv cannot check it for runs that the backup does not
know.** If you are wrong, two runs can write the same tables. For the runs that it does know, the command refuses while
one may still be at work and names the compute to stop; run it again once that compute has stopped. If something of the
compute could not be deleted, Krishiv looks for it every five minutes, so wait a little longer. With `--all` the
other pipelines start all the same.

Each start is in the audit log of the pipeline's workspace as `pipeline.confirm_stopped`.

## On a new machine

1. Install the same minor version of Krishiv and start it. Do not set it up.
2. Put the storage of the tables and volumes back from your own copy.
3. When the backups are in a store of your own, give the `restore` service the settings file and the credentials file, as
   [Install: Backups](../reference/install.md#backups) shows for `backup-worker`.
4. Run the restore with the kit.
5. Run `bin/krishiv-host backup init --replace <new kit file>`: the new machine has other backup keys than the kit's. It writes
   a new kit, so name a file that does not exist yet.

## With your own Postgres

`bin/krishiv-host restore` works with the Postgres of the install. With another server, make an empty database that the owner
role owns, and run the steps yourself with `platformd`. The kit is read from standard input:

```sh
platformd restore prepare <new database> <backup id> < krishiv-backup-kit   # with --dry-run to only try it
# stop platformd and backup-worker, rename the two databases, then:
platformd restore authority <backup id> < krishiv-backup-kit
platformd restore check-files
# start both again, look around, and stop everything of the old install. Then:
platformd restore check-files
platformd restore release
```

`check-files` compares the tables with the restored rows, and finds a table that changed after the backup. `release`
refuses until it ran.

`platformd restore authority --undo <backup id>` puts the authority from before back.

## When a restore is refused

Each of these stops before the install changes:

| Message | What to do |
|---|---|
| `the kit is for installation …`, `the backup was made with the keys …` | Use the kit of that install and of that time |
| `the install authority in the kit is not the one of the backup` | Use the kit that was written after the authority last changed. After each change, write a new one: `bin/krishiv-host backup kit <old kit> <new kit>` |
| `the backup's manifest was changed or was not signed by this installation`, `part … is missing or was changed` | Do not use this backup. Take another one |
| `the backup … is in none of the stores` | Check the id, and that the `restore` service can reach the store |
| The backup is of another version | Install the version it names, restore, then upgrade |
