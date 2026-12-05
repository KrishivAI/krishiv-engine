#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Goldens for JSON records holding strings that fail at their last character, from a real Spark 4.3.0
(docker `apache/spark:4.3.0`, local[1], PERMISSIVE, line mode, no options).

Generates records `{"a":1,<one member>,"t":"k"}` with one to three strings `"\\x01"` at any depth of the schema
below (seeds 1 and 2), and records with two column members, sometimes a member `u` the schema lacks and the members
shuffled, with one to four such strings (seeds 3 and 4; seed 5 also makes a column member the string itself);
seeded, so the same seeds give the same records. Reads them with Spark and writes whether each record is kept (`a` is
1) or lost (every column null), and marks a kept record whose `t` is null (`t_lost`). `krishiv-io`'s
`json::failed_strings_tests` reads every record in two modes (`multiLine` false and true) and checks the same.

    python3 tests/scripts/gen_json_failed_strings.py tests/fixtures/spark-4.3.0/json-failed-strings.json
"""

import json
import pathlib
import random
import subprocess
import sys
import tempfile

IMAGE = "apache/spark:4.3.0"
SEEDS = (1, 2)
WIDE_SEEDS = (3, 4)
# Wide records whose column members are sometimes the failed string itself.
BARE_SEEDS = (5,)
PER_SEED = 800
PAIR = "struct<x:string,y:bigint>"
SCHEMA = (
    f"a bigint, s {PAIR}, m map<string,string>, ms map<string,{PAIR}>, s3 struct<l:array<{PAIR}>,y:bigint>, "
    f"s4 struct<q:{PAIR},y:bigint>, s5 struct<l:array<map<string,string>>,y:bigint>, "
    f"s6 struct<l:array<array<{PAIR}>>,y:bigint>, mm map<string,map<string,string>>, "
    f"l2 array<struct<q:{PAIR},y:bigint>>, s7 struct<m:map<string,string>,y:bigint>, ll array<array<{PAIR}>>, "
    "lm array<map<string,string>>, t string, _corrupt_record string"
)
SCALA = """
val sc = "%s"
val df = spark.read.schema(sc).json("/w/records.txt")
df.collect().foreach(r => println("@@" + (if (r.isNullAt(0)) "L" else "K") + (if (r.isNullAt(13)) "-" else "t")))
System.exit(0)
"""


def records(seed: int, n: int, wide: bool = False, bare: bool = False) -> list[str]:
    """The records of one seed: one column member (the generator of the #1155 review at 72a33240f), or with
    `wide` two column members, sometimes `u`, sometimes shuffled (the shape of the review at bff0c838e); with
    `bare` a column member is also the failed string itself (the review at e511bd381)."""
    rnd = random.Random(seed)
    q = '"\x01"'

    def sleaf() -> str:
        r = rnd.random()
        for w, v in [
            (0.45, '"ok"'),
            (0.22, q),
            (0.07, "[" + q + "]"),
            (0.06, '{"z":' + q + "}"),
            (0.04, '{"z":[' + q + "]}"),
            (0.04, '[{"z":' + q + "}]"),
            (0.03, "[[" + q + "]]"),
            (0.03, '{"z":1}'),
            (0.02, "[" + q + ',{"z":' + q + "}]"),
            (0.02, '[{"z":' + q + "}," + q + "]"),
            (0.02, "[1," + q + "]"),
        ]:
            if r < w:
                return v
            r -= w
        return '"ok"'

    def ileaf() -> str:
        return q if rnd.random() < 0.25 else "3"

    def members(ms: list[tuple[str, str]]) -> str:
        return "{" + ",".join(f'"{k}":{v}' for k, v in ms) + "}"

    def p() -> str:
        ms = [("x", sleaf())]
        if rnd.random() < 0.75:
            ms.append(("y", ileaf()))
        if rnd.random() < 0.15:
            ms.append(("zz", rnd.choice([q, "1", '{"r":' + q + "}"])))
        if rnd.random() < 0.15:
            rnd.shuffle(ms)
        return members(ms)

    def lst(f) -> str:
        k = rnd.choice([1, 2, 2, 3])
        return "[" + ",".join(f() for _ in range(k)) + "]"

    def mp(f) -> str:
        k = rnd.choice([1, 2, 2])
        return members([(key, f()) for key in ["k", "j", "h"][:k]])

    def withy(name: str, f) -> str:
        ms = [(name, f())]
        if rnd.random() < 0.8:
            ms.append(("y", ileaf()))
        if rnd.random() < 0.1:
            ms.append(("zz", rnd.choice([q, "1"])))
        if rnd.random() < 0.1:
            rnd.shuffle(ms)
        return members(ms)

    cols = {
        "s": p,
        "m": lambda: mp(sleaf),
        "ms": lambda: mp(p),
        "s3": lambda: withy("l", lambda: lst(p)),
        "s4": lambda: withy("q", p),
        "s5": lambda: withy("l", lambda: lst(lambda: mp(sleaf))),
        "s6": lambda: withy("l", lambda: lst(lambda: lst(p))),
        "mm": lambda: mp(lambda: mp(sleaf)),
        "l2": lambda: lst(lambda: withy("q", p)),
        "s7": lambda: withy("m", lambda: mp(sleaf)),
        "ll": lambda: lst(lambda: lst(p)),
        "lm": lambda: lst(lambda: mp(sleaf)),
    }
    seen: set[str] = set()
    out: list[str] = []
    while len(out) < n:
        if wide:
            ms = [(c, q if bare and rnd.random() < 0.25 else cols[c]()) for c in rnd.sample(list(cols), 2)]
            if rnd.random() < 0.3:
                ms.append(("u", rnd.choice([q, '{"r":' + q + "}", "[" + q + "]", "1"])))
            ms.append(("t", '"k"'))
            if rnd.random() < 0.2:
                rnd.shuffle(ms)
            r = members([("a", "1"), *ms])
            k = r.count("\x01")
            if k < 1 or k > 4 or (k == 1 and rnd.random() < 0.7):
                continue
        else:
            c = rnd.choice(list(cols))
            v = cols[c]()
            k = v.count("\x01")
            if k < 1 or k > 3 or (k == 1 and rnd.random() < 0.7):
                continue
            r = f'{{"a":1,"{c}":{v},"t":"k"}}'
        if r in seen:
            continue
        seen.add(r)
        out.append(r)
    return out


def main() -> None:
    out = pathlib.Path(sys.argv[1])
    recs = [r for seed in SEEDS for r in records(seed, PER_SEED)]
    recs += [r for seed in WIDE_SEEDS for r in records(seed, PER_SEED, wide=True)]
    recs += [r for seed in BARE_SEEDS for r in records(seed, PER_SEED, wide=True, bare=True)]
    work = pathlib.Path(tempfile.mkdtemp(prefix="krishiv-failed-strings-"))
    (work / "records.txt").write_bytes(("\n".join(recs) + "\n").encode())
    (work / "probe.scala").write_text(SCALA % SCHEMA)
    # The image runs as its own user: the inputs must be readable by it.
    work.chmod(0o755)
    for f in work.iterdir():
        f.chmod(0o644)
    run = subprocess.run(
        [
            *["docker", "run", "--rm", "-v", f"{work}:/w:ro", IMAGE],
            *["/opt/spark/bin/spark-shell", "--master", "local[1]", "-i", "/w/probe.scala"],
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    got = [line[2:] for line in run.stdout.splitlines() if line.startswith("@@")]
    if len(got) != len(recs):
        sys.exit(f"spark returned {len(got)} rows for {len(recs)} records")
    write(out, recs, [g[0] == "K" for g in got], [g == "K-" for g in got])


def write(out: pathlib.Path, recs: list[str], kept: list[bool], t_lost: list[bool]) -> None:
    """The golden, one record per line; `t_lost` marks a kept record whose column `t` is null."""
    head = {
        "spark": IMAGE,
        "generator": (
            f"tests/scripts/gen_json_failed_strings.py, seeds {list(SEEDS)}, wide seeds {list(WIDE_SEEDS)} and "
            f"{list(BARE_SEEDS)}, "
            f"{PER_SEED} records each"
        ),
        "schema": SCHEMA,
    }
    rows = ",\n".join(
        json.dumps({"record": r, "kept": k, **({"t_lost": True} if t else {})})
        for r, k, t in zip(recs, kept, t_lost, strict=True)
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(head)[:-1] + ', "rows": [\n' + rows + "\n]}\n")


if __name__ == "__main__":
    main()
