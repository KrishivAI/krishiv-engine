---
description: "The console's Health page: whether a workspace is healthy, and why its queries failed, week by week."
---

# Health

**Health** shows whether a workspace is healthy and why its queries fail. Every member of the workspace sees the
same figures. They are counts and error classes: the page names no person and shows no query text.
It opens from the menu "…" on **Activity**.

## State now

The first panels show the workspace's **Computes** and its **Queries** of the last 24 hours. The page reads them again
every 30 seconds.

| State | What it means |
|---|---|
| OK | The check found nothing to look at. |
| Needs attention | Something is worth a look; the panel says what. |
| Failing | The part has failed. |
| Could not be read | The check itself failed or took too long. This does not say whether the part works. |

**Queries** needs attention in two cases:

- A query ended more than 5 minutes ago and its cause is not known yet.
- At least 20 queries ended, and 5% or more of them failed or were cancelled for a cause that is not in the query
  itself, such as a compute that was lost.

## Failures by cause

When a query fails, the platform's diagnosis rules look for the cause. **Failures by cause** counts the failed queries
of this week and the three before it. Weeks start on Monday at 00:00 UTC.

| Column | What it counts |
|---|---|
| Failures | The queries that failed, and those cancelled for a reason other than a person, such as a time limit. |
| Explained | Failures a rule found the cause of. |
| Not explained | Failures no rule covers. |
| Not diagnosed yet | Failures whose diagnosis has not run yet. It runs a few minutes after the query ends. A cancelled query is counted only once it is diagnosed. |
| Share explained | Explained failures as a share of the diagnosed ones, so without those not diagnosed yet. |
| Most frequent causes | The three most frequent causes, and how many failures had another one. |

The causes come from fixed rules; no AI model reads the failures. A failure keeps the cause it got when it was
diagnosed, so a rule that a later version adds does not change the counts of earlier failures.

**Errors no rule explains** lists the most frequent error classes of the failures that are not explained.

When the query history is kept for a shorter time than these weeks, the page says for how many days it is kept. A week
that is only partly kept is marked, and its counts are too low.

The API answers the same figures at `GET /api/v1/w/{ws}/failure-causes`. Its parameter `weeks` takes 1 to 12, and is 4
when absent.
