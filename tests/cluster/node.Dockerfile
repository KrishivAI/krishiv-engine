# SPDX-License-Identifier: Apache-2.0
# The image of every container `cluster.py` starts; the program under test is mounted into it. `cluster.py` builds it
# on first use, without a context. iproute2 changes the network rules, libfaketime shifts the clock, python3 runs the
# programs of the self-test, busybox-static is its example of a program libfaketime cannot reach.
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd
RUN apt-get update -qq \
    && apt-get install -qq -y --no-install-recommends iproute2 libfaketime python3 busybox-static \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dpkg -L libfaketime | grep 'libfaketimeMT.so.1$')" /usr/lib/libfaketimeMT.so.1
