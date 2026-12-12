Python data sources: a cached `spark.read.format("my_source").load()` stays cached when its last DataFrame goes, until `unpersist()` or `clearCache()`, as in Spark.
