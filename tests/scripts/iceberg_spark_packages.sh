# SPDX-License-Identifier: Apache-2.0
# Sourced by the Iceberg scripts that run Spark in Docker (iceberg_roundtrip.sh, iceberg_write_conformance.sh).
# The Iceberg runtime comes from Maven through Spark's --packages. A fetch from Maven Central can fail for a moment
# (nightly 47602767536: "iceberg-spark-runtime-4.1_2.13;1.12.0: not found" for a release that is on Central), so
# the jar is resolved once, with retries, into an Ivy cache under <out> that every later Spark run reuses.
ICEBERG_PACKAGES="org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"

# spark_submit <out> <image> <script> [args...]: spark-submit in <image> with <out> mounted at the same path (Iceberg
# metadata holds absolute paths), tests/scripts at /scripts and the shared Ivy cache.
spark_submit() {
    local out="$1" image="$2"
    shift 2
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$out:$out" -v /etc/passwd:/etc/passwd:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit "$image" \
        --packages "$ICEBERG_PACKAGES" --conf "spark.jars.ivy=$out/ivy" "$@"
}

# resolve_iceberg_packages <out> <image>: fill the Ivy cache, up to 3 attempts 30 s and 60 s apart.
resolve_iceberg_packages() {
    local out="$1" image="$2" attempt
    printf 'pass\n' >"$out/resolve.py"
    for attempt in 1 2 3; do
        if spark_submit "$out" "$image" "$out/resolve.py"; then
            return 0
        fi
        if [ "$attempt" -lt 3 ]; then
            echo "resolving $ICEBERG_PACKAGES failed (attempt $attempt of 3); retrying in $((attempt * 30)) s" >&2
            sleep $((attempt * 30))
        fi
    done
    echo "could not resolve $ICEBERG_PACKAGES after 3 attempts" >&2
    return 1
}
