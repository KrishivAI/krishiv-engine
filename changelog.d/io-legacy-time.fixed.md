JSON and CSV file reads take a timestamp's text as written first: a trailing zone such as `Etc/GMT+1` is read (it was
read as NULL), and ` GMT` is dropped only by the fallback after the first reading fails, as Spark does. A
`timestampNTZFormat` pattern has no fallback to the default grammar, and naming one no longer turns off the
`TIMESTAMP` fallback.
