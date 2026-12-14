# SPDX-License-Identifier: Apache-2.0
"""Writes lz4-linked-blocks.lz4: one LZ4 frame as liblz4 writes it by default
(64 KiB blocks, each linked to the history of the ones before it), holding
300,000 bytes that repeat a 3,001-byte pseudo-random pattern. Each block after
the first starts with matches into the block before it, which a decoder that
treats blocks as independent gets wrong.

The test `lz4_linked_blocks_from_liblz4` in
crates/krishiv-io/src/mcap/codec.rs builds the same bytes and reads the frame.

Written with the `lz4` Python package 4.4.5 (liblz4 1.9.4):
    python make-lz4-linked.py lz4-linked-blocks.lz4
"""

import sys

import lz4.frame


def data() -> bytes:
    x = 0x9E3779B9
    pattern = bytearray()
    for _ in range(3001):
        x ^= (x << 13) & 0xFFFFFFFF
        x ^= x >> 17
        x ^= (x << 5) & 0xFFFFFFFF
        pattern.append(x & 0xFF)
    return bytes(pattern[i % 3001] for i in range(300_000))


def main() -> None:
    d = data()
    frame = lz4.frame.compress(d)
    info = lz4.frame.get_frame_info(frame)
    assert info["block_linked"] and info["block_size"] == 64 << 10
    assert lz4.frame.decompress(frame) == d
    with open(sys.argv[1], "wb") as out:
        out.write(frame)


if __name__ == "__main__":
    main()
