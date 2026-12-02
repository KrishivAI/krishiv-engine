// SPDX-License-Identifier: Apache-2.0
// Spark 4.3.0 probe for pathGlobFilter character classes (#1116; crates/krishiv-exec/src/files/path_filters.rs
// `check_ranges`). Fed to spark-shell on stdin with a directory holding `data/x.csv` (`a\n1\n`) mounted at /w:
//   docker run --rm -i -e HOME=/tmp -v <dir>:/w:ro apache/spark:4.3.0 /opt/spark/bin/spark-shell \
//     --master 'local[1]' < tests/scripts/path_glob_filter_probe.scala | grep -o '@@.*'
for (g <- Seq("[z-a]*", "[b-a]*", "[a-a]*", "[!z-a]*", "x[9-0]", "[]*", "[!]*", "[]", "[]]*", "[]-a]*",
    "[z-?]*", "[?-a]*", "[a-*]*", "[x\\-a]*", "[a-]*", "[-a]*", "[!]]*",
    "[^]*", "[^-A]*", "[^a]*", "[a^]*", "[^^]*", "[!^]*", "[a-.]*", "[)-(]*", "^o*",
    "[", "[[]*", "{a", "{a,b", "a\\", "o\\ld*")) {
  val r = try {
    "rows=" + spark.read.schema("a string").option("pathGlobFilter", g).csv("/w/data").count()
  } catch { case e: Throwable => "ERR " + e.getClass.getSimpleName + ": " + e.getMessage }
  println("@@ " + g + " " + r)
}
