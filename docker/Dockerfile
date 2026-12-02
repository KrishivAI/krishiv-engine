# SPDX-License-Identifier: Apache-2.0
# The official Krishiv image: `krishiv` with the server, Spark Connect, Arrow Flight SQL, the web
# console, Delta and Iceberg tables (with Iceberg REST catalogs) and the cloud object stores (S3, GCS, Azure).
#
#   docker buildx build -f docker/Dockerfile -t krishiv .          (context: the repository root)
#   docker run --rm -p 15002:15002 -p 8080:8080 krishiv ...         (see docker/README.md)
#
# Ports: 15002 Spark Connect and Arrow Flight SQL (one listener), 8080 admin (/healthz, /readyz,
# /metrics, the web console). The server refuses 0.0.0.0 without authentication and TLS (ADR 0046), so
# docker/entrypoint.sh supplies both: the token from KRISHIV_AUTH_TOKEN (or a secret file, or one it
# generates) and a self-signed certificate it generates on first start. See docker/README.md.

# Base images are pinned by digest; refresh with `docker pull <tag>` + `docker image inspect --format "{{index .RepoDigests 0}}" <tag>`.
FROM rust:1.99.1-slim-bookworm@sha256:f2c004e3d2d8b547e8cf7ffbc29205385f4e71d23e53e4e383065db5e9f822cd AS build
ARG KRISHIV_GIT_SHA=unknown
ENV KRISHIV_GIT_SHA=${KRISHIV_GIT_SHA} \
    CARGO_INCREMENTAL=0 \
    CARGO_TERM_COLOR=never
# The image's cargo features: the build and its third-party notices read the same list.
ARG KRISHIV_FEATURES=server,connect,flight-sql,cloud,ui,delta,iceberg,catalog-iceberg-rest
WORKDIR /src
# python3: .github/scripts/third_party_notices.py writes the image's third-party notices.
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
COPY . .
# TARGETARCH is set by buildx (amd64, arm64).
ARG TARGETARCH
# The generic x86-64 / armv8 baseline (no target-cpu), so the image runs on any host of its arch.
# On amd64 the PGO profile of the release builds (pgo/, xtask/src/pgo.rs; the flags are those
# `cargo xtask pgo use` prints), as for the compat binary; there is no arm64 profile. The profile
# applies only to crates with the training build's ids (version, features, --target; `cargo xtask
# pgo check-ids`, done here without xtask: every krishiv crate the provenance names and this build has
# must carry the recorded id). The decompressed profile must have the provenance's sha256, as in `pgo use`.
# KRISHIV_FEATURES is binaries.yml's RELEASE_FEATURES (an xtask test keeps them equal).
# KRISHIV_PGO_CHECK=strict fails the build on ids that are not the profile's (publish-docker.yml, and
# docker.yml per .github/scripts/pgo-check-mode.sh); the default warns, as a stale profile costs speed only.
ARG KRISHIV_PGO_CHECK=warn
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    if [ "$TARGETARCH" = amd64 ]; then \
        TRIPLE=x86_64-unknown-linux-gnu \
        && apt-get update && apt-get install -y --no-install-recommends zstd && rm -rf /var/lib/apt/lists/* \
        && zstd -q -d -f pgo/krishiv-x86_64.profdata.zst -o /tmp/krishiv-x86_64.profdata \
        && sha=$(sha256sum /tmp/krishiv-x86_64.profdata | cut -d' ' -f1) \
        && { grep -qF "sha256 = \"$sha\"" pgo/krishiv-x86_64.provenance.toml \
             || { echo "the PGO profile's sha256 $sha is not its provenance's (rerun cargo xtask pgo train)" >&2; exit 1; }; } \
        && export RUSTFLAGS="-Cprofile-use=/tmp/krishiv-x86_64.profdata -C llvm-args=-pgso=false"; \
    else \
        TRIPLE=aarch64-unknown-linux-gnu; \
    fi \
    && cargo build --profile dist --locked --target "$TRIPLE" -p krishiv-cli \
        --features "$KRISHIV_FEATURES" \
    && if [ "$TARGETARCH" = amd64 ]; then \
        bad=0; same=0; \
        for rec in $(grep -oE '"Cs[0-9A-Za-z]+_[0-9]+krishiv_[a-z_]+"' pgo/krishiv-x86_64.provenance.toml | tr -d '"'); do \
            name=$(printf '%s' "$rec" | sed -E 's/^Cs[0-9A-Za-z]+_[0-9]+//'); \
            rlib=$(ls -t target/"$TRIPLE"/dist/deps/lib"$name"-*.rlib 2>/dev/null | head -n 1); \
            [ -n "$rlib" ] || continue; \
            id=$(grep -aoE "Cs[0-9A-Za-z]{1,11}_${#name}$name" "$rlib" | sort | uniq -c | sort -rn | awk 'NR==1 {print $2}'); \
            if [ "$id" = "$rec" ]; then same=$((same + 1)); \
            else echo "krishiv crate $name: id $id is not the PGO profile's $rec (rerun cargo xtask pgo train)" >&2; bad=1; fi; \
        done; \
        [ "$same" -gt 0 ] || { echo "no krishiv crate of this build is in the PGO profile" >&2; bad=1; }; \
        [ "$bad" = 0 ] || [ "$KRISHIV_PGO_CHECK" != strict ]; \
    fi \
    && install -D target/"$TRIPLE"/dist/krishiv /out/krishiv \
    && python3 -I .github/scripts/third_party_notices.py --package krishiv-cli \
        --cargo-args "--features $KRISHIV_FEATURES" --target "$TRIPLE" \
        --title "the krishiv container image" --out /out/doc/THIRD-PARTY-NOTICES.txt \
    && cp LICENSE NOTICE /out/doc/

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
# OCI image labels: `source` links a GHCR package to this repository and `description` is shown on
# its page. A build passes the version and commit; without them the labels say `unknown`.
ARG KRISHIV_VERSION=unknown
ARG KRISHIV_GIT_SHA=unknown
LABEL org.opencontainers.image.source="https://github.com/KrishivAI/krishiv-engine" \
    org.opencontainers.image.description="Krishiv server: Spark Connect, Arrow Flight SQL and the web console. Runs Spark SQL and PySpark without the JVM." \
    org.opencontainers.image.licenses="Apache-2.0" \
    org.opencontainers.image.version="${KRISHIV_VERSION}" \
    org.opencontainers.image.revision="${KRISHIV_GIT_SHA}"
# ca-certificates: TLS to object stores; curl: the health check; openssl: the first-start certificate.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl openssl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 krishiv \
    && useradd --system --uid 10001 --gid krishiv --home-dir /var/lib/krishiv --create-home --shell /usr/sbin/nologin krishiv \
    && install -d -o 10001 -g 10001 /data /var/lib/krishiv/tls
VOLUME /data
COPY --from=build /out/krishiv /usr/local/bin/krishiv
# Krishiv's license and notice, and the third-party crates linked into the binary with their license texts.
COPY --from=build /out/doc/ /usr/share/doc/krishiv/
COPY docker/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
USER 10001:10001
WORKDIR /var/lib/krishiv
EXPOSE 15002 8080
# `/healthz` answers over plain HTTP, or over HTTPS when TLS is configured (a self-signed
# certificate is fine from inside the container).
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz >/dev/null || curl -fskS https://127.0.0.1:8080/healthz >/dev/null || exit 1
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["server"]
