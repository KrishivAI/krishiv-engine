---
description: "The console's Dashboards and Alerts pages: put query results on one page, filter them, bring an earlier version back, and check a query's answer against a limit."
---

# Dashboards and alerts

A **dashboard** puts the results of several queries on one page. An **alert** runs a saved query and says whether a
condition holds. The console has a page for each, and each lists only what you may read.

## Who can see and change them

The admins of a workspace can create dashboards and alerts in it. What you create is yours: you can read, change and
delete it. Everybody else needs the right in the workspace, which its admins have:

| To | You need |
|---|---|
| Open one, and see its earlier versions | `READ` |
| Change one, or bring an earlier version back | `WRITE` |
| Delete one | `MANAGE` |

A dashboard or alert that you may not read is not listed, and its address answers "No such dashboard" or "No such
alert". You cannot share a single dashboard or alert yet. The [access model](../reference/identity/access.md) explains
the verbs.

Reading a dashboard is not reading its data. Its queries run **as you**, so two people can see different numbers on
the same dashboard. A panel whose data you may not read says "Not available to you", and the other panels still show.
An alert is different: it runs as one person, and everyone who may open it sees the number it observes.

## Read a dashboard

The queries of all panels run together on the dashboard's compute, or on the workspace's default compute if the
dashboard names none. This also holds for a saved query that names another compute. You need `RUN` on the compute.

- **Period**: the last minutes, hours, days or weeks, or **Custom** with a start and an end. Every panel gets the
  same start and end.
- **Filters**: the values the author lets you choose. **All** means that no value is set.
- **Refresh** runs the queries again. A dashboard can also refresh by itself every 1, 5, 15 or 60 minutes while it is
  open.
- **As of** on a panel is the time of its result.
- **Show as a table** shows the rows behind a chart.

If a panel has no result, it says why: the saved query is missing, the query failed or was cancelled, or its result is
no longer kept. In the last case, choose **Refresh**.

## Make a dashboard

Choose **New dashboard**, and give it a title and a name. The name is used in addresses and by the API, and cannot be
changed later. Editing needs a screen at least 768 pixels wide.

A panel's rows come from a saved query or from SQL that you write in the panel. It can also be text in Markdown.

| Show as | What it needs |
|---|---|
| Number | The column with the number. If the query returns two rows, the panel also shows the change from the previous period |
| Line, Bars | The column that runs across, and one or more columns that go up |
| Table | Nothing more |

To place a panel, drag it or use the keyboard: the arrow keys move it, Shift and an arrow key resize it, and Escape puts
it back.

### Filters and the period

A filter has a name, and a query reads its value as `:name`. A query reads the period as `:time_from` and
`:time_to`; the end is not part of the range. The values are passed to the query as typed parameters. They never become
part of its text.

| Values | What the reader sees |
|---|---|
| Any text | A box to type in |
| A list | The values you wrote down |
| From a saved query | The first column of that query, which runs as the reader |

When the reader chooses **All**, the parameter is `NULL`. Write the query so that `NULL` filters nothing:

```sql
WHERE (:region IS NULL OR region = :region)
  AND ordered_at >= :time_from AND ordered_at < :time_to
```

### Limits

| | |
|---|---|
| Panels on a dashboard | 48 |
| Filters on a dashboard | 16 |
| SQL in a panel | 1 MiB |
| Name of a dashboard, filter or alert | 64 characters: a small letter first, then small letters, digits and `_` |
| Longest "last …" period | 3,660 days |

### When two people edit

If somebody saved the dashboard while you were editing, the console puts their changes beside yours. Where both of you
changed the same thing, it keeps yours and names it. Check the dashboard, then save again.

## Bring an earlier version back

Every save keeps a version. Saves by the same person within a minute of the first one share a version. **History** lists
the versions, newest first. Press one to see what it changed against the version before it, or how it differs from the
current one.

**Restore this version** saves the old content as a new version, so nothing is lost and you can go back again. If
somebody saved in the meantime, nothing is restored, and the history shows their version.

## Alerts

> **Draft.** Nothing is sent when an alert's state changes, because there are no notification destinations yet. Open the
> alert to see its state.

### Make an alert

Alerts are on **Activity**, under the tab **Alerts**. Save the query in the SQL editor first. Then choose **New alert**
and set the query, its column, whether the number is above, below or equal to a limit, and how often it is checked: every
5 or 15 minutes, every hour or every day. The alert looks at the first value of the column.

**More settings** in that window opens the full form:

- **Saved query**: the alert keeps a copy of the query as it is when you save. If the query changes later, the alert
  still runs its copy and tells you so. Edit and save the alert to use the new text.
- **Trigger when**: the first, lowest, highest or average value of a column, or its sum, passes a limit, or the query
  returns any row. Numbers are compared to about 15 digits. For an exact comparison, write it into the query and choose
  **The query returns any row**.
- **Evaluate every**: 1 to 1,440 minutes.

**More options** in the form has the rest:

- **Name**: used in code and in the API. It follows the title until you change it, and cannot be changed after the alert
  is made.
- **Must hold for**: 0 to 1,440 minutes. With 0, the first evaluation that meets the condition triggers the alert.
- **When there is no data**: show No data, or count it as OK or as Triggered.

The alert runs as the person who saved it last, with that person's rights. A workspace can have 100 alerts that are
turned on.

### States

| State | Meaning |
|---|---|
| OK | The condition did not hold |
| Triggered | The condition held for as long as you asked |
| No data | The query returned no row, or the value was empty |
| Error | The query could not be run or its answer not compared. The alert says why |
| Not evaluated yet | No evaluation has been recorded |
| Off | Somebody turned it off |

Only the person an alert runs as can turn it on again. If someone else edits and saves it, it runs as them from then
on, and they can turn it on.

**Evaluations** lists the evaluations that were recorded, newest first. The newest 1,000 of an alert are kept, for at
most 30 days.

### On its schedule

The server checks an alert that is turned on every so many minutes, and starts at most about 10 seconds late when the
workspace has fewer than four checks under way. Before each check it asks whether the person the alert runs as may still
use the compute. If not, nothing runs, and the alert shows Error with `KRISHIV_ALERT_RUN_AS_REFUSED`. A check that takes
longer than 15 minutes is stopped and shows Error with `KRISHIV_ALERT_TIMED_OUT`.

The query of each check is in the query history, with its text, as a query of the person the alert runs as. The alert
keeps the error class of a failed check and not the engine's message.

### Events

The server keeps an event for each time an alert triggers. It opens when the state becomes Triggered and closes at the
first check that finds the condition no longer holds. A check that ends in Error or No data leaves it open. A second kind
of event is open while the person the alert runs as may not run it, or while the compute that its query names
does not exist.

Turning the alert off, or saving it with another query, parameters or condition, closes its events. Any save closes the
second kind. Deleting the alert deletes them. A closed event is kept for 30 days.

Nothing is sent for an event yet, and the console has no page for them. Read them with
`GET /api/v1/w/{ws}/alert-events`; `?rule=` with the alert's id keeps those of one alert. They have the kind `chart`, and
`subject_kind` is `alert` or `alert_run_as`. The alert's id and name show only to those who may read the alert: the person
who made it and the workspace's admins.

### Evaluate now

**Evaluate now** runs the query once with your rights and shows the answer. It does not change the alert's state and is
not added to **Evaluations**. It gives up after 25 seconds.

One alert is evaluated once at a time, and a workspace evaluates at most four alerts at a time. Each `platformd` process
counts its own. Over the limit, the call is refused with `429`: wait until one has ended and try again. A call refused
for this limit is not in the audit log; an evaluation that starts is.

### What an evaluation costs

An evaluation uses the alert's compute. If the compute has stopped because it was idle, the evaluation starts it, and it
is billed while it runs. If a person stopped the compute, or it reached its spending cap, the query does not run, and
the alert, or **Evaluate now**, says why.

## From the API

The console uses the public API: `/api/v1/w/{ws}/dashboards` and `/api/v1/w/{ws}/alerts`. The
[API overview](../reference/api/index.md) explains errors, paging and versions.

A dashboard can store a `time_range`, and a run can send its own, which wins. It is `last_24h`, with `m`, `h`, `d` or
`w` as the unit and at most ten years, or two RFC 3339 instants with a `/` between them. When a run is refused with
`400` because the range does not read, the error's field says which one: `time_range` is the run's, `document` is the
dashboard's. In the second case correct the dashboard, or send a `time_range` with the run.
