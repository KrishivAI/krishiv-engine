# SPDX-License-Identifier: Apache-2.0
# The official Krishiv image: `krishiv` with the server, Spark Connect, Arrow Flight SQL, the web
# console, Delta and Iceberg tables (with Iceberg REST catalogs) and the cloud object stores (S3, GCS, Azure).
#
#   docker buildx build -f docker/Dockerfile -t krishiv .          (context: the repository root)
#   docker run --rm -p 15002:15002 -p 8080:8080 krishiv ...         (see docker/README.md)
#
# Ports: 15002 Spark Connect and Arrow Flight SQL (one listener), 8080 admin (/healthz, /readyz,
# /metrics, the web console). The server refuses 0.0.0.0 without authentication and TLS (ADR 0046), so
# `krishiv container-entrypoint` supplies both: the token from KRISHIV_AUTH_TOKEN (or a secret file, or
# one it generates) and a self-signed certificate it generates on first start. See docker/README.md.
#
# The runtime is distroless (glibc, CA certificates; no shell, no package manager). For a shell, build
# the debug variant (adds busybox): --build-arg RUNTIME_BASE=base-debug.

# Base images are pinned by digest; refresh with `docker pull <tag>` + `docker image inspect --format "{{index .RepoDigests 0}}" <tag>`.
# Keep `base` and `base-debug` on the same distroless release. BuildKit builds only the stage RUNTIME_BASE names.
ARG RUNTIME_BASE=base
FROM gcr.io/distroless/cc-debian12:latest@sha256:e5d81ddde149641e2a9ba55be4545bc125c67de07508b03ba4c22e6eb0ded5aa AS base
FROM gcr.io/distroless/cc-debian12:debug@sha256:bc3546a529388660b583cc85ca6559927652d54391dc8059419d7b4bf3921154 AS base-debug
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
# The generic x86-64 / armv8 baseline (no target-cpu), so the image runs on any host of its arch.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --profile dist --locked -p krishiv-cli \
        --features "$KRISHIV_FEATURES" \
    && install -D target/dist/krishiv /out/krishiv \
    && python3 -I .github/scripts/third_party_notices.py --package krishiv-cli \
        --cargo-args "--features $KRISHIV_FEATURES" --target "$(rustc -vV | sed -n 's/^host: //p')" \
        --title "the krishiv container image" --out /out/doc/THIRD-PARTY-NOTICES.txt \
    && cp LICENSE NOTICE /out/doc/
# The runtime image has no shell to run these in: its directories and users are made here.
RUN mkdir -p /out/data /out/home/tls /out/etc \
    && printf '%s\n' 'root:x:0:0:root:/root:/sbin/nologin' 'nobody:x:65534:65534:nobody:/nonexistent:/sbin/nologin' \
        'nonroot:x:65532:65532:nonroot:/home/nonroot:/sbin/nologin' \
        'krishiv:x:10001:10001::/var/lib/krishiv:/sbin/nologin' > /out/etc/passwd \
    && printf '%s\n' 'root:x:0:' 'nobody:x:65534:' 'nonroot:x:65532:' 'krishiv:x:10001:' > /out/etc/group

FROM ${RUNTIME_BASE} AS runtime
COPY --from=build /out/etc/passwd /out/etc/group /etc/
COPY --from=build --chown=10001:10001 /out/data /data
COPY --from=build --chown=10001:10001 /out/home /var/lib/krishiv
VOLUME /data
COPY --from=build /out/krishiv /usr/local/bin/krishiv
ENV HOME=/var/lib/krishiv
# Krishiv's license and notice, and the third-party crates linked into the binary with their license texts.
COPY --from=build /out/doc/ /usr/share/doc/krishiv/
USER 10001:10001
WORKDIR /var/lib/krishiv
EXPOSE 15002 8080
# `/healthz` answers over plain HTTP, or over HTTPS when TLS is configured.
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
    CMD ["/usr/local/bin/krishiv", "health", "--timeout-seconds", "2"]
ENTRYPOINT ["/usr/local/bin/krishiv", "container-entrypoint"]
CMD ["server"]
