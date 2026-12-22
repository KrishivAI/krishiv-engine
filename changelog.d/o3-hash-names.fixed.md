A local file whose name ends in `#` and digits (such as `x#123`) is read as Spark reads it on Linux and macOS; a
directory read left it out with no error (Windows still leaves it out). A dynamic partition overwrite of a directory
without a commit log no longer deletes such a file from a partition it does not write.
A dynamic partition overwrite of a directory with a commit log no longer deletes an unlogged file older than an hour
from a partition it does not write, or from the directory's root; Spark keeps both.
An append whose commit was held up until a later overwrite had deleted its files is reported as a conflict; it was
reported as committed.
