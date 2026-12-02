JSON reads follow Spark 4.3.0 for strings Jackson cannot read and for values in string columns: malformed UTF-8, control
characters and bad escapes corrupt the record and read on as Spark does, in lines and with `multiLine`; with an `encoding`
a string column takes Jackson's compact text of an object, array or number.
Inference finds only the corrupt-record column in such a record.
