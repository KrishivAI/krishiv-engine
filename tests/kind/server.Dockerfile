# SPDX-License-Identifier: Apache-2.0
# The server image of the kind test: a debug `krishiv` built on the runner, with the user, folders and entry point
# of the released image (docker/Dockerfile), on an Ubuntu base. The released image takes over an hour to build (fat LTO).
# The context is a folder that holds only the binary.
FROM ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b
RUN groupadd --gid 10001 krishiv \
    && useradd --uid 10001 --gid 10001 --home-dir /var/lib/krishiv --no-create-home --shell /usr/sbin/nologin krishiv \
    && mkdir -p /data /var/lib/krishiv/tls && chown -R 10001:10001 /data /var/lib/krishiv
COPY krishiv /usr/local/bin/krishiv
ENV HOME=/var/lib/krishiv
USER 10001:10001
WORKDIR /var/lib/krishiv
VOLUME /data
ENTRYPOINT ["/usr/local/bin/krishiv", "container-entrypoint"]
CMD ["server"]
