JSON reads follow Spark 4.3.0 for strings Jackson cannot read and for values in string columns: malformed UTF-8, control
characters and bad escapes corrupt the record and read on as Spark does, in lines and with `multiLine`; with an `encoding`
a string column takes Jackson's compact text of an object, array or number.
Inference finds only the corrupt-record column in such a record.
`+INF`, `-INF` and `+Infinity` read as numbers and `-NaN` does not, as in Spark; an encoded surrogate in malformed UTF-8 is
one replacement character in JSON and CSV reads.
A JSON read of lines in `US-ASCII` or `ISO-8859-1` without a `lineSep` fails with Spark's message, and `from_json` gives a
string field Jackson's text of a number (`1e2` is `100.0`, `NaN` is `"NaN"`); `INF` without a sign is no number.
Under the 3.5 profile, or with `spark.sql.json.enableExactStringParsing` off, a string column takes Jackson's text of other
values whatever the `encoding`; under profiles before 4.2 a JSON read takes encoded surrogates and field names with a lone
surrogate.
