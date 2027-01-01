# Spark streaming: stateful Python (`transformWithState`, `applyInPandasWithState`; G19, T033)

Observed on real Spark runs in local mode; each `spark-<ver>.json` is written whole by
`tests/scripts/gen_streaming_stateful_python_goldens.py` (usage in its docstring), never edited by hand. File: 4.2.0 (source
tag v4.2.0, commit 32f7299). No other version was run, so the rules below are for 4.2.0 only.

`crates/krishiv-udf-pool/tests/stateful_goldens.rs` replays every case with the same Python code through a session and
real workers; `crates/krishiv-stream/src/stateful/tests/golden.rs` replays part of them on the operator alone. `log` lists what the user's code was called with, in order,
per batch: `data <key> <values> wm=<watermark>`, `timer <key> <time> wm=<watermark>`, and what each state call returned.

## `transformWithState`: calls and timers

1. **A batch calls the data of every key first, then the due timers by time, then key**
   (`tws-order-of-data-and-timers`, `tws-batch-query`). The null key is a key, and comes first (`tws-state-of-other-keys`).
2. **The watermark the code sees is -1 with time mode None, and in a batch query.** With EventTime it is 0 in the first batch,
   then in ms (`tws-late-rows`); without a watermark it stays 0 (`tws-event-time-without-watermark`).
3. **A timer is due at `time <= watermark`** (`tws-timer-at-the-watermark`) or at `time <=` the batch's processing time
   (`tws-processing-time-timers`). A data call can register a timer already due: it fires in the same batch
   (`tws-timer-in-the-past`).
4. **A timer registered while one fires, and already due, fires in the next batch** (`tws-timer-registered-while-firing`).
   Registering the very time that is firing is lost (`tws-timer-registered-again-while-firing`).
5. **A timer deleted by a data call does not fire** (`tws-timer-deleted-by-data`); one deleted by an earlier timer of its key
   in the same batch still does (`tws-timer-deleted-while-firing`).
6. **Registering a time twice gives one timer, and deleting an unknown time is no error.** `listTimers` is not in the order of
   the times but of their little-endian bytes, as the state store's keys are `UnsafeRow`s (`tws-timer-calls`,
   `tws-timer-registered-while-firing`). Without a time mode Spark's call never answers (`tws-errors-in-calls`, `list`).
7. **A batch query fires every registered processing-time timer at its end** (`tws-batch-query`).

## `transformWithState`: state

8. **A value updated with a row of nulls exists**; `get` without state is None (`tws-value-calls`).
9. **A list's `put` replaces and `appendList` adds** (`tws-list-calls`). An empty list given to either is
   `ILLEGAL_STATE_STORE_VALUE.EMPTY_LIST_VALUE` (`tws-list-empty`).
10. **A map iterates shorter keys first**, and does not exist once its last key is removed (`tws-map-calls`).
11. **State is kept also when the code does not read its input, or writes after its last output** (`tws-input-not-read`,
    `group-state-input-not-read`,
    `tws-state-written-after-the-last-output`). State and timers survive a restart (`tws-restart-keeps-state`), and
    `deleteIfExists` in a later run removes the state (`tws-delete-if-exists`).
12. **Initial state is given in batch 0 only, before the data**, not again after a restart (`tws-initial-state`). Two initial
    rows of a key come in one call (`tws-initial-state-twice-for-a-key`).

## `applyInPandasWithState`

13. **A batch calls the data first, then the groups that timed out** (`group-state-order-of-data-and-timeouts`).
14. **An event-time timeout is due at `time < watermark`, not at the watermark itself**
    (`group-state-timeout-at-the-watermark`). A timer of rule 3 is due at it.
15. **A data call that changes nothing and sets no timeout leaves the old timeout**
    (`group-state-timeout-is-dropped-by-a-call`; the case's name is the question it asked, not the answer).
16. **A group without state can time out**, with `exists` False (`group-state-remove-with-a-timeout`).
17. **A timed-out call can set the timeout again** and is called again in a later batch
    (`group-state-processing-time-timeout`).
18. **A batch query is refused** with `_LEGACY_ERROR_TEMP_3176` (`group-state-batch-query`).

What the state object's calls return is in `group-state-calls`. Its null text key is nan because the run had pandas 3.1.1;
with pandas 2 it is None.

## Errors and numbers

19. **Complete mode is refused** with `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION` (`tws-output-modes`); unknown modes are
    `STATEFUL_PROCESSOR_UNKNOWN_TIME_MODE` and `STREAMING_OUTPUT_MODE.INVALID` (`tws-bad-arguments`).
20. **An exception of the user's code ends the query with `STREAM_FAILED`** (`tws-user-code-raises`,
    `group-state-failures`). `raised` holds the Python errors named in the message.
21. Errors a call raises inside the code are in `tws-errors-in-calls` and `group-state-errors-in-calls`. Some end Spark's state
    server, and the next call then hangs. That is a Spark defect Krishiv does not copy; such calls have a query each.
22. The eval types on the Connect wire are in `eval-types`.

23. **A restart may rename the fields of a state variable or make them NOT NULL, and may change nothing else**
    (`tws-restart-changes-a-variable`). Another field type or count, and NOT NULL made nullable, are
    `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE`; another map key type, and a map in place of a value or the reverse, are
    `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`; a list in place of a value is `STATE_STORE_INVALID_VARIABLE_TYPE_CHANGE`; another
    time or output mode is `STATE_STORE_INVALID_CONFIG_AFTER_RESTART`. All are inside `STREAM_FAILED`.

## Late rows

24. **Late rows are dropped only when the watermark is the clock**: time mode EventTime (`tws-late-rows`) or EventTimeTimeout
    (`group-state-late-rows`). With any other mode the code sees every row (`tws-late-rows-without-time-mode`, and NoTimeout in
    `group-state-late-rows`). Source: `TransformWithStateExec.scala:304`, `FlatMapGroupsWithStateExec.scala:142`.
25. **Late is event time `<=` the previous batch's watermark**: the first batch that has a new watermark still takes rows below
    it. A row without an event time is never late.

## Time to live (`tws-ttl`)

26. **A value lives for its variable's duration after the last write**; a read does not extend it. Each list element and map
    entry has its own life, and an expired one is left out of a list or map that still has others.
27. **A map entry that is removed and put back goes at the expiry of the removed one**, before its own duration is over;
    one written over without `removeKey` does not. The cause is in the source: `MapStateImplWithTTL.removeKey` leaves the
    entry of the expiry index, and the sweep at the end of a batch deletes what the index names without reading the value.
    Krishiv does the same.

## What the cases do not show

- Late rows with a processing-time mode or timeout: the rule for them (rule 23) is read from the source, not run.
