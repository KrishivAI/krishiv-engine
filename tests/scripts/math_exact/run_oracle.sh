#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run MathOracle on the JVM inside a pinned Spark image: ./run_oracle.sh <image> <inputs.bin> <outdir>  (pairs.bin beside inputs.bin)
# No engine path: JVM only (nothing heavy). On aarch64 run the same script on an aarch64 host.
set -euo pipefail
img=${1:?image, e.g. apache/spark:4.2.0}; inp=$(realpath "$2"); pairs=$(dirname "$inp")/pairs.bin; out=$(realpath -m "$3")
here=$(cd "$(dirname "$0")" && pwd); mkdir -p "$out"
docker run --rm --user "$(id -u)" -v "$here":/src:ro -v "$inp":/in/inputs.bin:ro -v "$pairs":/in/pairs.bin:ro -v "$out":/out \
  --entrypoint /bin/bash "$img" -c 'mkdir -p /tmp/c && /opt/java/openjdk/bin/javac -d /tmp/c /src/MathOracle.java && /opt/java/openjdk/bin/java -cp /tmp/c MathOracle /in/inputs.bin /in/pairs.bin /out'
