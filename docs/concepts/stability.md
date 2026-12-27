---
description: "Krishiv follows semantic versioning; what may break in a 0.x release and what never does."
---

<!-- SPDX-License-Identifier: Apache-2.0 -->
# API stability

Krishiv follows [semantic versioning](https://semver.org). While the major version is 0, a **minor** release
(0.x.0) may break the public API; a patch release (0.x.y) never does. From 1.0 only a major release breaks.

## What is public

- The Rust crates `krishiv`, `krishiv-session` and `krishiv-udf-sdk`. Their API is snapshotted in
  `crates/<crate>/public-api.txt`, and the nightly `public-api` job fails when the code and the snapshot differ,
  so every API change is a visible diff in its PR.
- The Python package `krishiv`. Its names and signatures are snapshotted in `python/public-api.txt`, and the
  `python-quality` job fails when the source and the snapshot differ (`python tests/scripts/python_public_api.py --write` updates it).
- SQL and DataFrame behaviour that Spark defines: it matches Spark for the supported versions (see
  [Spark compatibility](compatibility.md) and [known differences](known-differences.md)). A fix that moves
  Krishiv closer to Spark is not a breaking change.
- Configuration keys `krishiv.*`, and the on-disk and wire formats, which carry a version: release N reads N-1.

## What is not

- Anything under `krishiv.experimental.*`, and Cargo features named `unstable-*` (for example `unstable-ir`).
- Other workspace crates, which are implementation detail even when they are published.
- Items documented as internal or hidden from the docs.

## Interface stability

Interfaces that programs and tools read, other than the Rust and Python APIs above:

| Interface | Stability | Notes |
|---|---|---|
| [Admin API](../reference/admin-api.md) (`krishiv.admin.v1`) | stable since 0.3 | additive changes only; a break is `admin.v2`; 0.3.0 and earlier builds still report `preview` |
| [Query events and the usage record](../guides/query-events.md) (`krishiv.event.v1`) | experimental since 0.3 | the event names and the `v1` envelope stay; fields may be added |
| [OpenLineage events](../guides/openlineage.md) (`krishiv.openlineage.*`) | experimental since 0.4 | names of jobs and datasets may change in a minor release |
| [`system.*` tables](../reference/system-tables.md) | experimental since 0.3 | columns may be added or renamed in a minor release |
| [`system.capabilities`](../reference/system-tables.md#systemcapabilities) | stable since 0.3 | the row shape and the `surface` rows; the `feature` row names, the `format` rows and the `version` and `replaces_since` rows are experimental |
| [Connector SDK](../connectors/sdk.md) (`krishiv-connector-sdk`) | experimental since 0.4 | behind `krishiv.experimental.connectorSdk`; the traits may change in any release, with a `0.0.x` bump |
| Error classes and SQLSTATE | stable since 0.3 | Spark's classes and the `KRISHIV_*` classes; the message text is not stable |

## Breaking changes and deprecation

- Every breaking change is listed under a "Breaking" heading in the changelog for its release.
- A deprecated item stays for at least one minor release, with `#[deprecated]` (Rust) or a `DeprecationWarning`
  (Python) naming the replacement. Security fixes and Spark-exactness fixes may shorten this; the changelog says so.
- A config key is renamed by keeping the old name as an alias for one minor.

## Checks

- `public-api` (nightly): the snapshot diff above.
- `semver-checks` (nightly): `cargo-semver-checks` against the last release tag (`v0.2.0` for
  the 0.3 line). It is **blocking**. A minor release below 1.0 may break, so the job checks it as a major release and
  writes the list of breaks to its summary for the changelog's "Breaking" section; a patch release may not break.
