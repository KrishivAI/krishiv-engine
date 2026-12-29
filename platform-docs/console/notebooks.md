---
description: "Notebooks in the Krishiv console: SQL, Python and Markdown cells, choosing a compute, the Python kernel, saving, versions and Git."
---

# Notebooks

> **Draft.** The notebook page of the console is merged, and `platformd` serves sessions, tickets and the
> who-is-editing record. The part that reads, saves and runs a notebook for the page is still in review, so a
> notebook does not open on an install yet. This release's server does not answer the Git routes
> yet, so a notebook shows no **Git** button (see [Git](#git)).
> **+ New** > **Notebook** opens **Files** and does not create a file yet.

A notebook is an `.ipynb` file in a volume. It holds SQL, Python and Markdown cells. Its address,
`/w/{ws}/notebooks/{file}`, names the file by its id, so the address still works after a rename or a move.

The SQL is the engine's, which follows Spark SQL: see the
[Spark SQL reference](https://spark.apache.org/docs/latest/sql-ref.html).

## Cells

**Add cell** adds a SQL, Python or Markdown cell. A cell can be moved up or down, changed to another type or deleted.

Keys follow Jupyter. With a cell selected, not its text:

| Key | What it does |
|---|---|
| `Enter` | Edit the cell. `Esc` leaves the text again |
| `Shift Enter` | Run the cell and go to the next one |
| `Ctrl Enter` (`Cmd Enter` on a Mac) | Run the cell and stay |
| `Up` or `K`, `Down` or `J` | Select the cell above or below |
| `A`, `B` | Add a cell above or below |
| `M`, `Y` | Make it Markdown or code |
| `D` `D` | Delete the cell |

**Run all** runs the cells from the top, each after the one above it ended, and stops at the first that fails.

## Compute

The compute picker lists the computes you may use and shows the price per hour while the chosen one runs. With no
compute shared with you, ask a workspace admin for one. See [computes and cost](computes-and-cost.md).

Each SQL cell runs as a statement of its own. Settings, `USE` and temporary views last for that cell only. To use
them in a query, put both in one Python cell with `spark.sql`.

## Python kernel

Python cells run on a kernel that belongs to your session of the notebook. It starts when you first need it, and the
page shows the stages: queued, sandbox, environment, kernel and session.

| Button | What it does |
|---|---|
| **Interrupt** | Stops the cell that runs |
| **Restart** | Starts the kernel again, so its variables are gone |
| **Stop kernel** | Ends the kernel |

A kernel also stops after being idle, after 24 hours, when an admin stops it or when it fails. The page says which.
Outputs and the file are kept. If some output was not stored before the stop, the page says that too.

A session with no running kernel ends after two hours without use. One person can have 20 sessions at a time in a
workspace.

## Outputs

- A SQL cell shows its rows. **Profile** opens the query's profile.
- Output that uses HTML or JavaScript is not run on this page. Open the notebook in JupyterLab to see it.
- A file can carry outputs that whoever wrote it saved into it. They are hidden until you choose **Show them**,
  because you see them through your access to the file, whatever your access to the tables. The next save by the page
  writes the file without them, and the version before keeps them.
- **Clear outputs** deletes your stored outputs. **Download with my outputs** gives you the `.ipynb` with them in it.

## Saving and editing together

The page saves your edits by itself, at most every five seconds. If a save fails, it tries again.

One person edits a notebook at a time. While someone else is editing, you can read it and run its cells. If someone
takes over editing, or a newer version was saved after you opened it, your later edits are not saved over theirs.

The page is read-only when you may not change the file, when a newer version of Krishiv saved it, or when it is over
16 MiB.

## Versions

**Versions** lists the kept versions with who saved each and when. A change made outside the platform is marked as
such. Open a version to read it. **Restore this version** makes it the current one; the version it replaces stays in
the list.

## Git

Not offered yet: the console shows no **Git** button until the server serves the working-copy routes. When it
does, it works as follows.

For a notebook in one of your working copies of a Git repository, **Git** shows the branch and the changed files and
lets you pull, commit, push, switch branch and discard changes. Notebooks are committed without their outputs. When
a pull brings conflicts, choose **Keep mine**, **Take theirs** or your edited text for each file, then commit the
merge, or abort it.

Submodules are not fetched, and Git LFS files stay pointers.
