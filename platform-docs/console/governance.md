---
description: "Governed tags in the console: make a tag with a fixed list of values, put it on data, and give read access to everything that carries it."
---

# Governed tags

A governed tag is a label for the data in a workspace, such as `sensitivity` with the values `public`, `internal` and
`restricted`. The tag has an owner and a fixed list of values, so everyone labels the same thing the same way. A
grant on a tag also gives access to the data that carries it.

Open **Settings** in a workspace, then **Tags**. You see only the tags you may use.

## Make a tag

Select **New tag** and fill in:

| Field | Rule |
|---|---|
| Key | At most 255 characters, without `=` or `/`. Unique in the workspace; capital and small letters count as the same. It cannot be changed later. Keys that start with `krishiv.` are reserved: the console does not list such tags |
| Allowed values | One on each line, at most 100. With none, the tag takes no value |
| Description | At most 2,000 characters. Everyone who may use the tag reads it |

You need `CREATE TAG` on the workspace. The tag is yours: you own it and can change or delete it. Someone else needs
`MANAGE` on the tag for that.

You cannot take away a value that is still on some data or that a grant names. Change those first.

Two people can edit a tag at the same time. Values that someone else added while your form was open stay on the tag when
you save. If you both changed the description, or both saved at the same moment, the console tells you and saves
nothing: the list shows the tag as it is now, and your form keeps what you typed. Select **Save tag** again to add your
values to theirs. A description you changed then replaces theirs.

## Put a tag on data

Open the tag and select **Put on data**. Type the full name of a catalog, a schema or something in a schema, for example
`main.sales.orders`, and choose a value. A tag can go on a catalog, foreign catalog, schema, table, view, materialized
view, streaming table or volume.

For anything with columns (a table, view, materialized view or streaming table) you can also name one column. The
column's name is not checked, so type it as the table has it.

You need `WRITE` on the tag and `MANAGE` on the data. If the data already carries the tag, it gets the new value.

The tag's page lists the data it is on, with who put it there and when. It lists only data that you may see, so
someone else can see a longer or a shorter list.

## Give access through a tag

`READ` on a tag gives read access to the data that carries it. Data that gets the tag later is included, and data
that loses the tag is not covered any more.

- A grant on the tag counts for every value. A grant on one value counts for that value only.
- A tag on a catalog or a schema also covers what is in it.
- A tag on a **column** gives no access. It is a label only.

The console has no form for a grant on a tag yet. Use the API: `POST /api/v1/w/{ws}/grants`, see the
[access model](../reference/identity/access.md).

Putting on a tag, or taking one off, can therefore change who reads the data. Check the tag's grants first.

## Delete a tag

Deleting a tag takes it off all data and removes the grants on it. People who could read data only through the tag
lose that access. This cannot be undone.

## Row filters and column masks

The console has no pages for row filters and column masks yet.
