---
description: "What a client of the Krishiv Platform API can rely on between releases: open values, preview routes and deprecations."
---

# Deprecations and compatibility

> **Draft.** The API is not served by a release yet (see the [API overview](index.md)). This page states the
> rules of version 1 and what the merged code already does about them. It is updated as the checks land.

## Version 1 changes only by adding

Under `/api/v1/`, a later release may add a resource, an operation or an action, an optional request field or
parameter, an answer field, an error `code`, or a new value of an open field. It does not remove or rename any
of these, make an optional input required, or change a field's type or meaning.

Write your client so that it:

- ignores answer fields it does not know;
- survives a value it does not know in an open field. Every state, kind and code is open: the error `code`, an
  operation's `state`, and every other one. In `openapi.json`, such a field of an answer is
  `{"anyOf": [{"type": "string", "enum": [known values]}, {"type": "string"}], "x-krishiv-open": true}`, so a
  client that validates an answer against the document accepts a value added later, and a generator reads the
  known values from the first branch. For an unknown error `code`, act on the HTTP status;
- sends only the values its server knows in an open field of a request (a query parameter such as `state`, or a
  body field such as `theme`). The server that answers checks them and refuses a value its release does not know
  with `400 invalid_request`, so in a request the document gives the closed list, `{"type": "string", "enum":
  [known values], "x-krishiv-open": true}`. Call `GET /api/v1/version` before you send a value newer than the
  server's release;
- sends only the fields an operation documents, because the server refuses an unknown request field with
  `400 invalid_request`. During an upgrade an older server may answer, so call `GET /api/v1/version` before you
  use a field or an operation that is newer than the server's release.

## Preview routes

A route can be marked preview. Every answer of a preview route carries the header `Krishiv-Stability: preview`,
and `GET /api/v1/version` lists it with `"preview": true` if it is deprecated. A preview route may change with
one release's notice. No public route is preview yet.

## Deprecations

A deprecated operation is listed in `GET /api/v1/version` under `deprecated`, with the release that deprecated
it (`deprecated_since`) and, once it is set, its sunset date (`sunset_at`). The route table refuses a sunset date
on an operation that is not deprecated. No operation is deprecated yet.

The changelog also lists every deprecation under its own heading.

## Not here yet

These parts of the rules arrive with later pull requests, and this page will describe them when they merge:

- the CI check that compares each new `openapi.json` with the last released one and refuses a breaking change;
- the `Deprecation` and `Sunset` headers on the answers of a deprecated operation, and the `410` it answers after
  its sunset;
- the deprecation window, and the notices in the console and the CLI.
