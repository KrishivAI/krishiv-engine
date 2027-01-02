---
description: "The console's Computes, Compute policies, Usage and Budgets pages: create and run a compute, limit what people may create, see who used what, and get an alert or stop queries when a month's use passes an amount."
---

# Computes and cost

A compute is an engine server that runs your statements. **Computes** in the console shows the ones you may use,
**Usage** shows what ran on them, and **Budgets** compares a month's use with an amount you set.

## The list of computes

Each row shows the compute's state, its size, how many queries run and wait, when it stops by itself, its engine
version and this month's use. You can filter by name, state and kind. A compute you may not use is not in the list.

| State | What it means |
|---|---|
| Running | It takes queries |
| Starting, Queued | It was asked to start; a queued one waits for its turn |
| Upgrading | It is moving to another engine version |
| Stopping | It takes no new queries, and those that run may finish |
| Stopped | It uses no machine |
| Failed, restarting | The engine stopped by itself and is being started again |
| Failed | The engine stopped by itself. Its page says why |
| Unreachable | A server you registered yourself does not answer. Its page gives the reason, for example a refused connection or certificate |

## Create a compute

Creating one needs `CREATE COMPUTE` on the workspace, which the roles operator and admin have. You own what you create.
A new compute is stopped until you start it.

Choose **New compute** on the list. The name, the size and the idle stop come first. The other settings are in the
section **Engine, limits and where it runs**, which is closed at first and says in its title line what is set in it. It
opens by itself when a setting in it needs correcting. Some settings have a help button next to them. **What it costs**
shows the price of the size, if the install has one.

| Setting | Values |
|---|---|
| Name | 1 to 63 lower-case letters, digits and dashes, starting with a letter and not ending with a dash. `default` is taken by the compute that setup made |
| Size | XS (4 CPU cores, 16 GiB of memory), S (8, 32), M (16, 64), L (32, 128) or XL (64, 256) |
| Stop when idle for | 15 minutes, 30 minutes (the default) or 1 hour, or never |
| Engine | This release's version (the default), a channel (stable, long-term support or preview), or a version you pin, such as `0.4` or `0.4.0` |
| Queries at once | A whole number. Empty means the engine's default |
| Memory per query, GiB | A number with up to 3 decimals. Empty means the engine's default |
| Time limit per query, minutes | A number with up to 3 decimals that comes to whole seconds: 1.5 is 90 seconds. Empty means the engine's default |
| Runs as | A local process or a Docker container, as far as the install offers them |

On an install on one machine a size is a plan and not a limit: the engine keeps its queries within 80% of the size's
memory, but nothing stops its process from using more. See [What an install starts](../reference/install.md).

You can edit these later, except the name, the size and **Runs as**. A new engine version or new limits are used from
the next restart.

If someone else changed the compute while you were typing, **Save** tells you so. A setting that only they changed now
shows their value. For a setting you both changed, the form keeps yours and names theirs: check it, then save again.

To change the size, the console names the command `krishiv compute resize`. The command line tool does not have this
command yet. The API does: `POST /api/v1/w/{ws}/computes/{compute}:resize`.

## Start, stop and delete

| Action | Needs | What happens |
|---|---|---|
| Start | `RUN` | The compute starts |
| Stop | `MANAGE` | Running queries get up to 5 minutes to finish. It then stays stopped until someone chooses **Start** |
| Edit | `MANAGE` | The new settings are saved. A new engine version or new limits wait for the next restart |
| Delete | `MANAGE` | You type the name to confirm. Running queries get up to 5 minutes to finish, and the name is free at once |

A query still running after those 5 minutes is ended.

> **Draft.** A running compute does not see a catalog that was made after it started. Choose **Stop**, then **Start**, to
> use the new catalog in SQL.

A compute that stopped by itself because it was idle starts again on the next query. One that a person stopped does
not.

A start can be refused, for example because the install has no room for one more compute, or because the engine failed
several times in a row. The console gives the reason.

A start that waits, for example because the backend cannot be reached, is tried again until its time is up. The
compute's events and the field `start_waiting` of the API say what it waits for.

After an upgrade a compute can be set to an engine version that the new release does not have. It starts on the release's
engine, and its page says so: "Set to 0.4, runs 0.5.1: this release has no 0.4".

The **Connect** panel on a compute's page has the settings for PySpark, JDBC, Flight SQL and MCP. On an install on one
machine, drivers cannot reach a compute yet; see [What an install starts](../reference/install.md).

The [access model](../reference/identity/access.md) explains the verbs and roles.

## Queries running on a compute

The API lists what runs or waits on a compute now, the oldest first, whichever client sent it:
`GET /api/v1/w/{ws}/computes/{compute}/queries`. You need `RUN` on the compute and see your own queries. With `MANAGE`
you see everybody's. The text has `?` in place of every value, your own queries' too, as in the query
history, and a long one may be cut. When the values cannot be told apart, the whole text is `?`. Queries that have
ended are in the query history.

`POST /api/v1/w/{ws}/computes/{compute}/sessions/{session}/queries/{query}:cancel` cancels one of them: your own with
`RUN`, anybody's with `MANAGE`. A query id is unique only within its session, so name the session the list gives for
it: a query of another session with the same id runs on. The answer is an operation. Read it to see how the cancel
ended: `succeeded` when the query no longer runs, `failed` when it may still run. The audit log records who asked for
the cancel and how it ended. The query's own client gets the engine's error `KRISHIV_QUERY_KILLED`.

The compute must be running, and the platform must run it. The console has no page for this yet.

## Compute policies

A policy limits the computes that a team, a person or a service principal may own. Workspace admins set them under
**Settings**, **Compute policies**. Someone without a policy is not restricted.

A policy can limit:

- the sizes, as a list or as a largest size
- the shortest and longest time before an idle compute stops, and whether it may be set to never stop
- how many computes one owner has at once
- the kinds of work: SQL, notebooks, batch jobs, pipelines and agents

Each team, person or service principal has at most one policy. When several could apply:

- A person's own policy replaces those of their teams.
- Among the policies of their teams, one that allows the compute is enough. It must allow all of it: the size from one
  policy and the idle stop from another do not add up.
- The number of computes is the highest that any of those team policies gives. If one of them gives no number, there is
  no limit.

A policy applies when a compute is created or changed. **Computes outside their policy** lists those that were there
before it. They keep running until someone changes or stops them.

## Usage

**Usage** shows the queries that ended in a period and how long the computes ran: the last 7 or 30 days, this month or
last month, in UTC. Workspace admins see everyone's use. Others see their own queries, and the unused time of the
computes that their teams own.

The top of the page is always about this month, whatever period you choose. If the workspace has a budget of its own,
it shows what was used, what is expected by the end of the month, and the budget. A warning names each budget you can
see that is over or on its way over. The page checks the first 50 budgets; **Budgets** has them all.

Below it, one line names what grew most in the last 7 full days against the 7 days before. There is no line when the
growth is small, when the week before had no use, or when figures of either week are missing.

You can group by person, agent, job, compute, team, day or cost tag. An organization admin declares the cost tags, up
to 10, with `PUT /api/v1/org/cost-tags`.

- **Compute hours and core hours** count the time a compute ran, shared among the queries that ran on it. Time without
  a query is shown as free compute time, and time that belongs to no known query as not attributed.
- Hours are kept for 35 days. For a period that starts earlier the page shows the queries without hours, and it cannot
  group them by team or cost tag.
- The figures of the last hours can still change.
- On a wide screen, a bar in each row compares it with the highest row, for the figure you chose. There is none when you
  group by day.
- **Search by name** hides the other rows. **Download** saves all rows as a CSV file, also the hidden ones. When there
  are more groups than the page lists, the file has only the listed ones and its name ends in `-partial`.
- **Unknown person** is someone the platform has no name for. Their id is below it.

Workspace admins also see **Expected cost this month**, an estimate of what the workspace's computes will have cost
when the month ends: the cost so far, plus the median daily cost of the last 7 days for each day left. It is the same
rule as the forecast on **Budgets**. It appears once the month has enough days to work it out, and only when the install has a cost
rate for every size that ran. If a rate is missing, the page names the sizes. The API gives the same figure with
`GET /api/v1/w/{ws}/usage/forecast`.

The operator sets the currency and the cost of one hour of each compute size
([cost rates](../reference/settings.md#cost-rates)). The console shows cost in the currency's smallest unit (cents
for euros) and does not name the currency yet; the API's answers do, in `currency`. Cost is at the rates set now, so
changing a rate changes past figures too. A figure that used a size with no rate has no cost. Without rates the pages
show hours only, and a budget can only be in core hours.

### Advice on compute sizes

**Advice on sizes**, on the Usage page, names the computes that look too small or too large for the queries of the last
14 full days, in UTC. Only workspace admins see it, and only while there is advice. It changes nothing: you decide, and
you change the size yourself on the compute's page. The API gives the same with `GET /api/v1/w/{ws}/usage/size-advice`.

| Advice | When |
|---|---|
| The next larger size | On at least 3 of the days, a query spilled to disk or was stopped because it ran out of memory |
| The next smaller size | No query spilled, ran out of memory or waited 1 second or longer for its turn, and the queries that ran together would use at most 70% of the smaller size's memory and CPU |

- Each advice has the figures behind it. With a [cost rate](../reference/settings.md#cost-rates) for both sizes it also
  says what the change saves at most, or costs, in 30 days. A smaller compute can take longer for the same work.
- A compute that is not listed has no advice. That does not mean that its size is right.
- There is no advice for a compute with fewer than 100 queries or queries on fewer than 5 days, with figures missing
  for more than 5% of its queries, that had another size in those days, or that ran a pipeline. The same goes for
  registered and serverless computes, the computes of job runs, and a workspace that keeps its query history for less
  than 14 days.
- The advice counts the memory that the engine reports for a query. Python functions run in processes of their own, and
  what they use may not be in that figure: check a compute that runs many of them before you make it smaller.

## Budgets

**Budgets**, on the Usage page, sets an amount for each calendar month (UTC) and shows how much of it is used. A budget
alerts, and it can also stop running queries when it is used up. It never stops a compute. Workspace admins make and
change budgets. Others see those of their own teams.

| Setting | Values |
|---|---|
| For | The workspace, a team, a compute or a cost tag |
| Unit | Core hours or cost |
| Amount | A whole number from 1 to 5,000,000,000 |
| Alerts at | 1 to 5 percentages of the amount, each from 1 to 1,000 |
| Also alert | When the month is forecast to end over the amount, or when a day's use is more than twice what is usual for that weekday (the median of the four weeks before) and more than 1% of the amount |
| When used up | Only alert (the default), or also stop running queries |

**Edit** and **Delete** are in the menu at the end of each budget's row.

What a budget is for and its unit cannot be changed later. Make a new budget instead.

| State | What it means |
|---|---|
| Under | The use is below the amount, and the forecast is too |
| On its way over | The forecast for the end of the month is over the amount |
| Over | The use has passed the amount |
| Not known | The use cannot be worked out, and the page says what is missing |

> **Draft.** Alerts are shown on the budget's page, for this month and the last. They are not sent anywhere yet: there
> are no notification destinations, so look at the page to see them.

### Stop queries when a budget is used up

A budget for the workspace or a compute can stop running queries once its whole amount is used. Alerts at lower
percentages stop nothing.

- It stops queries started in the console and by agents. It does not stop queries of notebooks and other clients, data
  loads or jobs. They still count towards the budget.
- It is not a hard limit. Queries usually stop within 20 minutes after the budget is used up. New queries can still
  start, and they are stopped too.
- It ends with the month, or as soon as you raise the amount, change the setting back or delete the budget.
- The person whose query was stopped sees the name of the budget. Each stop is in the audit log.
