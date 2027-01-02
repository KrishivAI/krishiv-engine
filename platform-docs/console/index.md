---
description: "Find your way in the Krishiv console: Home, the menu, search and shortcuts, the theme, your profile and sign-in, and personal access tokens."
---

# The console

The console is the platform in a browser. Sign in with the address your Krishiv admin gave you; the
[quickstart](../quickstart.md) covers the first sign-in of a new installation. The console shows only what you may
use, so two people in the same workspace can see different menus.

## Find your way

You work in one workspace at a time. The switcher at the left of the top bar names it and lists the others you
belong to. Organization admins also find **Admin** there, see [Administration](admin.md).

The menu on the left has the pages of the workspace:

| Page | For |
|---|---|
| Home | Your default compute, recent work and first steps |
| Data | Tables, views and files, see [Data and files](catalog.md) |
| SQL | Writing and running queries |
| Dashboards | Saved charts, see [Dashboards and alerts](dashboards-and-alerts.md) |
| Activity | What needs you, what runs now and what happened, see [Activity](#activity) |
| Computes | The engines that run your work |
| Access, Audit, Usage, Settings | Running the workspace itself |

A page you may not use is not in the menu. In a narrow window the menu shrinks to icons, and on a phone it opens with
**Open menu**.

The top bar also has:

- **Compute**: which compute your queries run on.
- **New**: start a query, or create something you have the right to create.
- **Help**: the platform and API versions, which are useful in a support request.
- **Theme**: System, Light or Dark. The choice is saved to your profile and follows you to other browsers.
- Your profile menu: **My profile**, **My tokens**, **Sign out** and **Sign out everywhere**.

## Search and shortcuts

Press `/` or `Ctrl K` (`Cmd K` on a Mac), or click the search box, and type the name of a page or a command: go to a
page, create something, change the theme, sign out. The arrow keys move, Enter opens and Esc closes.

The search finds pages and commands. It does not look for tables or other objects; use **Go to** on the Data page
for those. It is not available in the Admin area.

## Home

- **Default compute** shows its name, state and size, and after how long without work it stops.
- **Recent work** lists the latest runs you may see, with their state and start.
- **Failed runs** lists the ones that need a look.
- **Get started** has the first steps: load the sample data, connect a database, connect from your laptop with
  `krishiv login`, and [connect an agent](../agents/connect-an-agent.md). The address an agent needs is shown there.
  Connecting a database appears only if you may create a connection.

If you belong to no workspace yet, the console opens on a page that says "No workspace yet". Ask your Krishiv admin to
add you to one. If you are an admin of the organization, **Open Workspaces** takes you to the page where you create one.

A new workspace usually takes a few minutes. The page says that it is still being created and opens it when it is
ready. If it takes longer, an admin can choose **Start again**.

## Activity

**Activity** is one list of queries, runs, alerts and requests. It has a tab for each of them that you may see.

- **Waits for you** is at the top: requests for access and changes that agents ask for, which you can decide.
- **Running now** comes next, then what happened today, yesterday and before.
- A run of a job stands at the time it was queued, and its line says how long it took.

Choose a row to see its details beside the list; on a phone they are a page of their own. From there you can cancel
or run a query again, or answer a request. In a wide window you can search for a person, table or job, and **Only
problems** leaves what failed. **Show more** goes further back.

[Alerts](dashboards-and-alerts.md#alerts) are made here, with **New alert**. The menu "…" leads to
[Health](monitoring.md).

## Your profile

Open **My profile** from the profile menu.

**You.** Change the name others see. Only an admin can change your email address.

**Sign-in.** Change your password and manage your second step. A password has at least 8 characters.

- Changing the password signs out your other browsers and command-line sign-ins. The browser you are in stays signed
  in.
- Your second step is a passkey or an authenticator app. You cannot remove the last one; add another first.
- You get ten recovery codes with your first passkey or authenticator app. Each works once. They are shown only once,
  so store them somewhere safe.

**Preferences.** Choose the theme and the time zone. The console shows dates and times in that zone; until you choose
one, it uses your browser's.

**Where you are signed in.** Each browser and command-line sign-in is listed with its address and when it was last
active. **This browser** comes first. To end another one, open the menu at the end of its row and choose **Sign out**.
**Sign out everywhere** asks once, then ends all of them, including the browser you are in. Personal access tokens keep
working; revoke those under **My tokens**.

## Personal access tokens

A personal access token is for a tool that cannot sign in by itself. If the tool can sign in, let it: the command
line uses `krishiv login`. [Tokens and drivers](../reference/identity/tokens.md) says which token suits which tool.

To create one, open **My tokens** and choose **New token**:

1. Give it a name that says where you will use it.
2. Under **Can**, choose what it may do: read, read and run jobs, or read and write. It can never do more than you.
3. Choose one workspace, or every workspace you can use.
4. Choose when it expires. The default is 90 days; your organization may set a shorter limit.
5. Copy the token. It is shown only once.

The list shows what each token can do, when it was last used and when it expires. Sign-ins made with `krishiv login`
are listed too. To stop a token, open the menu at the end of its row and choose **Revoke**. The console asks first,
because a revoked token stops working at once and cannot be brought back.

## What is shared with you, and by you

The menu "…" on the **Files** tab of Data has two lists for the workspace you are in:

- **Shared with me**: what other people shared with you, or with a team you are in. **From** says who shared it.
- **Shared by me**: what you shared with people, teams, service principals or agents. **To** says with whom.

Each row shows the access that was given: **Can use**, **Can view**, **Can run**, **Can edit** or **Can manage**. If
it has an end date, that is shown too, and the row leaves the list when the date passes. Choose a **Kind** to see only
tables, for example. **Show more** loads the next rows.

To change or end a share, open the object and choose **Share**.

If the list says "There may be more", the server stopped looking before the end. Choose a kind to narrow it.

## Next

- [Data and files](catalog.md)
- [Administration](admin.md), if you run the organization
- [Workspaces and tenancy](../concepts/workspaces-and-tenancy.md)
