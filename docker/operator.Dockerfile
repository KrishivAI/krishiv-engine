# SPDX-License-Identifier: Apache-2.0
# The image of the Kubernetes operator (crates/krishiv-cluster-operator). Build it from the repository's root:
#   docker buildx build -f docker/operator.Dockerfile -t krishiv-cluster-operator .
# The base images are those of docker/Dockerfile.
FROM rust:1.99.1-slim-bookworm@sha256:f2c004e3d2d8b547e8cf7ffbc29205385f4e71d23e53e4e383065db5e9f822cd AS build
WORKDIR /src
# python3 writes the third-party notices.
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    TRIPLE="$(rustc -vV | sed -n 's/^host: //p')" \
    && cargo build --release --locked --target "$TRIPLE" -p krishiv-cluster-operator \
    && install -D "target/$TRIPLE/release/krishiv-cluster-operator" /out/krishiv-cluster-operator \
    && mkdir -p /out/doc \
    && python3 -I .github/scripts/third_party_notices.py --package krishiv-cluster-operator \
        --cargo-args "" --target "$TRIPLE" \
        --title "the krishiv-cluster-operator container image" --out /out/doc/THIRD-PARTY-NOTICES.txt \
    && cp LICENSE NOTICE /out/doc/

FROM gcr.io/distroless/cc-debian12:latest@sha256:e5d81ddde149641e2a9ba55be4545bc125c67de07508b03ba4c22e6eb0ded5aa
LABEL org.opencontainers.image.source="https://github.com/KrishivAI/krishiv-engine" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/krishiv-cluster-operator /usr/local/bin/krishiv-cluster-operator
COPY --from=build /out/doc/ /usr/share/doc/krishiv/
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/krishiv-cluster-operator"]
