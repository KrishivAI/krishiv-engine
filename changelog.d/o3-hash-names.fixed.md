A local file whose name ends in `#` and digits (such as `x#123`) is read as Spark reads it; a directory read left it out
with no error. A dynamic partition overwrite no longer deletes such a file from a partition it does not write.
