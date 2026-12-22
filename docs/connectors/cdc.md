---
description: "Change data capture: not available in 0.3."
---

# Change data capture

**Source: no. Sink: no. Streaming: no.** The `krishiv-connectors-cdc` crate and the `cdc` cargo feature are reserved names with no code in 0.3. No artifact
reads a change stream. Delta's change data feed is a different thing: Krishiv reads it from a Delta table (see [Delta](delta.md)).

**What to do instead.** Land the changes as files and read them in batch, or apply them with `MERGE INTO` on a [Delta table](delta.md).
