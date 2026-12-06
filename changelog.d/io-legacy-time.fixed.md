JSON and CSV file reads take a timestamp's text as written first: a trailing zone such as `Etc/GMT+1` is read (it was
read as NULL), and ` GMT` is dropped only by the fallback after the first reading fails, as Spark does. A
`timestampNTZFormat` pattern has no fallback to the default grammar, and naming one no longer turns off the
`TIMESTAMP` fallback. A JSON `DATE` that no date grammar reads is read as a day count since the epoch
when the fallback is on (`"123"` is `1970-05-04`), with Java's integer rules, so other Unicode digits count too
(`from_json` as well); CSV has no such step.

On the Spark 3.5, 4.0 and 4.1 profiles a `builtin.f(..)` or `system.builtin.f(..)` call is refused as those releases
refuse it (`UNRESOLVED_ROUTINE`, and `REQUIRES_SINGLE_PART_NAMESPACE` for `system.builtin`): the qualifiers are
Spark 4.2's, and they resolved to the built-in on every profile.
