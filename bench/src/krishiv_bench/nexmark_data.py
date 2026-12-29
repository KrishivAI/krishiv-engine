# SPDX-License-Identifier: Apache-2.0
"""Seeded Nexmark event backlog: the JSON layout of nexmark/nexmark's Kafka source.

Person, auction and bid events come in the upstream proportion 1 : 3 : 46. Every chunk has its own RNG
stream, so a chunk's lines depend only on the seed and the event numbers in it.
"""

from __future__ import annotations

import hashlib
import json
import random
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path

VERSION = 1
CHUNK = 100_000
EPOCH_SIZE = 50
PERSONS_PER_EPOCH = 1
AUCTIONS_PER_EPOCH = 3
FIRST_ID = 1000
BASE_TIME = datetime(2024, 1, 1, 12, 0, 0)
STATES = ("AZ", "CA", "ID", "OR", "WA", "WY")
CITIES = ("Phoenix", "Los Angeles", "Boise", "Portland", "Seattle", "Cheyenne")
FIRST_NAMES = ("Peter", "Paul", "Luke", "John", "Saul", "Vicky", "Kate", "Julie", "Sarah", "Deiter")
LAST_NAMES = ("Shultz", "Abrams", "Spencer", "White", "Bartels", "Walton", "Smith", "Jones", "Noris")
HOT_CHANNELS = ("Google", "Facebook", "Baidu", "Apple")
SIDE_INPUT_KEYS = 10_000


def _timestamp(event: int, events_per_second: int) -> str:
    moment = BASE_TIME + timedelta(microseconds=event * 1_000_000 // events_per_second)
    return moment.strftime("%Y-%m-%d %H:%M:%S.") + f"{moment.microsecond // 1000:03}"


def _text(rng: random.Random, low: int, high: int) -> str:
    return "".join(rng.choices("abcdefghijklmnopqrstuvwxyz", k=rng.randint(low, high)))


def _recent(rng: random.Random, count: int, window: int, hot_share: float) -> int:
    """An id among the last `window` of `count` entities; `hot_share` of the picks take one hot entity."""
    if rng.random() < hot_share:
        return FIRST_ID + (count - 1) // 100 * 100
    return FIRST_ID + rng.randrange(max(0, count - window), count)


def _price(rng: random.Random) -> int:
    return int(10 ** (rng.random() * 6) * 100)


def event(number: int, rng: random.Random, events_per_second: int) -> dict:
    """Event `number` of the stream."""
    epoch, offset = divmod(number, EPOCH_SIZE)
    time = _timestamp(number, events_per_second)
    persons = epoch * PERSONS_PER_EPOCH + 1
    if offset < PERSONS_PER_EPOCH:
        name = f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}"
        where = rng.randrange(len(STATES))
        return {
            "event_type": 0,
            "person": {
                "id": FIRST_ID + epoch,
                "name": name,
                "emailAddress": f"{_text(rng, 4, 8)}@{_text(rng, 4, 8)}.com",
                "creditCard": " ".join(f"{rng.randrange(10_000):04}" for _ in range(4)),
                "city": CITIES[where],
                "state": STATES[where],
                "dateTime": time,
                "extra": _text(rng, 20, 60),
            },
        }
    if offset < PERSONS_PER_EPOCH + AUCTIONS_PER_EPOCH:
        initial = _price(rng)
        expires = number + rng.randint(2, 20) * events_per_second
        return {
            "event_type": 1,
            "auction": {
                "id": FIRST_ID + epoch * AUCTIONS_PER_EPOCH + offset - PERSONS_PER_EPOCH,
                "itemName": _text(rng, 5, 20),
                "description": _text(rng, 20, 80),
                "initialBid": initial,
                "reserve": initial + _price(rng),
                "dateTime": time,
                "expires": _timestamp(expires, events_per_second),
                "seller": _recent(rng, persons, 1000, 0.75),
                "category": rng.randint(10, 14),
                "extra": _text(rng, 20, 60),
            },
        }
    auctions = persons * AUCTIONS_PER_EPOCH
    if rng.random() < 0.5:
        channel = rng.choice(HOT_CHANNELS)
        channel_id = str(HOT_CHANNELS.index(channel))
    else:
        channel_id = str(rng.randrange(4, 10_000))
        channel = f"channel-{channel_id}"
    path = "/".join(_text(rng, 3, 6) for _ in range(3))
    return {
        "event_type": 2,
        "bid": {
            "auction": _recent(rng, auctions, 100, 0.5),
            "bidder": _recent(rng, persons, 1000, 0.25),
            "price": _price(rng),
            "channel": channel,
            "url": f"https://www.nexmark.com/{path}/item.htm?query=1&channel_id={channel_id}",
            "dateTime": time,
            "extra": _text(rng, 20, 60),
        },
    }


def lines(events: int, seed: int = 0, events_per_second: int = 10_000) -> Iterator[str]:
    """The backlog, one JSON document per event."""
    for start in range(0, events, CHUNK):
        rng = random.Random(f"nexmark:{seed}:{start // CHUNK}")
        for number in range(start, min(start + CHUNK, events)):
            yield json.dumps(event(number, rng, events_per_second), separators=(",", ":"))


def generate(root: Path, events: int, seed: int = 0, events_per_second: int = 10_000) -> Path:
    """Write `events.jsonl`, `side_input.csv` and `manifest.json` under a versioned directory.

    An existing complete directory is returned as it is: data is never regenerated in place. The checksums go to
    `$KRISHIV_DATA/manifests/`, like every other dataset's; a directory without them gets them if its events are
    still the generated ones.
    """
    from . import datasets

    out = root / "nexmark" / f"v{VERSION}" / f"e{events}_r{events_per_second}_s{seed}"
    checksums = f"nexmark-v{VERSION}-{out.name}"
    if (out / "manifest.json").exists():
        if not (datasets.data_root() / "manifests" / f"{checksums}.sha256").exists():
            generated = json.loads((out / "manifest.json").read_text())["events_sha256"]
            if datasets.sha256_file(out / "events.jsonl") != generated:
                raise RuntimeError(f"{out}/events.jsonl is not the generated file: delete the directory")
            datasets.write_manifest(out, checksums)
        return out
    out.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    with (out / "events.jsonl").open("w", encoding="ascii", newline="\n") as file:
        for line in lines(events, seed, events_per_second):
            file.write(line + "\n")
            digest.update((line + "\n").encode("ascii"))
    with (out / "side_input.csv").open("w", encoding="ascii", newline="\n") as file:
        file.writelines(f"{key},value-{key}\n" for key in range(SIDE_INPUT_KEYS))
    manifest = {
        "version": VERSION,
        "events": events,
        "seed": seed,
        "events_per_second": events_per_second,
        "events_sha256": digest.hexdigest(),
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    datasets.write_manifest(out, checksums)
    return out
