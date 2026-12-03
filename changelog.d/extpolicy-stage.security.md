The `external` access-policy provider keeps its prefetched answers and the policy versions they came from per analysis,
not per session: two analyses running at once in one Spark Connect session no longer reset each other's, so an analysis
that took allows from two policy versions is never fingerprinted with a trusted one.
