# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = [
#   "adbc-driver-flightsql==1.13.0",
#   "adbc-driver-manager==1.13.0",
#   "pyarrow>=17",
# ]
# ///
# SPDX-License-Identifier: Apache-2.0
"""The Python push ingest client (`krishiv.ingest`) against a real `krishiv server`.

    uv run --script tests/scripts/push_ingest.py --server target/debug/krishiv check
    uv run --script tests/scripts/push_ingest.py --server target/release/krishiv measure \
        --seconds 90 --linger 1 5 30

`check` streams numbered rows into a Delta table, kills the server (SIGKILL) again and again at
random moments, starts it on the same table, goes on after the offset the table holds, and then
compares: every row is there exactly once. The seed is printed; `--seed` repeats the kill times,
not the exact interleaving.

`measure` sends at a fixed rate for `--seconds` with each linger and prints the commits, the data
files, their mean size, and how long rows took from `append` to the answer that they are committed.

The script starts its own servers in a temporary directory and stops only those. Exit 0 when the
rows agree, 1 when they do not.
"""

from __future__ import annotations

import argparse
import importlib
import random
import re
import secrets
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import types
from pathlib import Path

import pyarrow as pa

SCHEMA = pa.schema([("n", pa.int64()), ("text", pa.string())])
READY = "krishiv server: Spark Connect on sc://"


def ingest_module():
    """`krishiv.ingest` from this checkout, without the compiled engine the package loads."""
    package = types.ModuleType("krishiv")
    package.__path__ = [str(Path(__file__).resolve().parents[2] / "python" / "krishiv")]
    sys.modules["krishiv"] = package
    return importlib.import_module("krishiv.ingest")


class Server:
    """A server of this script, with one admin token and one directory it may read and write."""

    def __init__(self, binary: Path, root: Path) -> None:
        self.killed = False
        self.token = secrets.token_hex(24)
        secret = root / "token"
        secret.touch(mode=0o600)
        secret.write_text(self.token)
        (root / "data").mkdir(exist_ok=True)
        # The server refuses a spill directory that others may write to.
        (root / "spill").mkdir(mode=0o700, exist_ok=True)
        conf = {
            "krishiv.spill.dir": root / "spill",
            "krishiv.io.local.allowedRoots": root / "data",
            "krishiv.auth.tokens.t.secret": f"file:{secret}",
            "krishiv.auth.tokens.t.principal": "producer",
            "krishiv.auth.tokens.t.role": "admin",
        }
        command = [str(binary), "server", "--allow-root", "--port", "0", "--connect-port", "0"]
        for key, value in conf.items():
            command += ["--conf", f"{key}={value}"]
        self.log = (root / "server.log").open("ab")
        self.process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=self.log, text=True)
        assert self.process.stdout is not None
        for line in self.process.stdout:
            if line.startswith(READY):
                self.address = re.split(r"[/;\s]", line.removeprefix(READY))[0]
                break
        else:
            raise SystemExit(f"the server did not start:\n{(root / 'server.log').read_text()[-4000:]}")
        # The pipe must not fill up while the server runs.
        threading.Thread(target=self.process.stdout.read, daemon=True).start()

    def sql(self, *statements: str) -> list[tuple]:
        """Runs the statements in one session and returns the rows of the last."""
        import adbc_driver_flightsql.dbapi as flight_sql  # ty: ignore[unresolved-import]  # the script's own uv env

        kwargs = {
            "adbc.flight.sql.rpc.with_cookie_middleware": "true",
            "adbc.flight.sql.authorization_header": f"Bearer {self.token}",
        }
        rows: list[tuple] = []
        with (
            flight_sql.connect(f"grpc://{self.address}", db_kwargs=kwargs, autocommit=True) as conn,
            conn.cursor() as cur,
        ):
            for statement in statements:
                cur.execute(statement)
                rows = cur.fetchall()
        return rows

    def kill(self) -> None:
        self.killed = True
        self.process.kill()
        self.process.wait()
        self.log.close()


def batch(first: int, count: int) -> pa.RecordBatch:
    numbers = range(first, first + count)
    return pa.record_batch([pa.array(numbers, pa.int64()), pa.array([f"row {n}" for n in numbers])], schema=SCHEMA)


def create(server: Server, name: str, path: Path) -> None:
    server.sql(f"CREATE TABLE IF NOT EXISTS {name} (n BIGINT, text STRING) USING delta LOCATION '{path}'")


def check(args: argparse.Namespace, ingest) -> int:
    seed = args.seed if args.seed is not None else secrets.randbelow(1 << 32)
    print(f"seed {seed}, {args.kills} kills")
    chance = random.Random(seed)
    goal = -1  # the offset of the last row ever sent; a row's offset is its number
    answered: int | None = None
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary).resolve()
        for round_ in range(args.kills + 1):
            server = Server(args.server, root)
            try:
                create(server, "t", root / "data" / "t")
                last_round = round_ == args.kills
                stream = ingest.open_stream(
                    f"grpc://{server.address}",
                    table="t",
                    stream_id="check",
                    schema=SCHEMA,
                    token=server.token,
                    resume=answered is not None,
                    linger=1.0,
                    retry_timeout=1.0,
                )
                held = stream.committed
                if answered is not None and (held is None or held < answered):
                    print(f"round {round_}: the table holds {held}, but {answered} was answered")
                    return 1
                following = 0 if held is None else held + 1
                killer = threading.Timer(chance.uniform(0.2, 4.0), server.kill)
                if not last_round:
                    killer.start()
                stop = time.monotonic() + 3.0
                try:
                    while not last_round or time.monotonic() < stop or following <= goal:
                        # Another cut of the rows than the one before the kill.
                        count = chance.randint(1, 500)
                        stream.append(batch(following, count), following + count - 1)
                        following += count
                        time.sleep(0.005)
                    stream.close()
                except ingest.IngestException as error:
                    if not server.killed:
                        raise  # also in a round that is to be killed: the kill is not the cause
                    print(f"round {round_}: ended by the kill ({error.getCondition()})")
                finally:
                    killer.join() if not last_round else None
                goal = max(goal, following - 1)
                answered = stream.committed if stream.committed is not None else answered
                print(f"round {round_}: started after {held}, sent up to {following - 1}, answered {answered}")
                if last_round:
                    total, distinct, low, high = server.sql(
                        "SELECT count(*), count(DISTINCT n), min(n), max(n) FROM t"
                    )[0]
                    want = (goal + 1, goal + 1, 0, goal)
                    print(f"rows {total}, distinct {distinct}, from {low} to {high}; expected {want}")
                    return 0 if (total, distinct, low, high) == want else 1
            finally:
                if server.process.poll() is None:
                    server.kill()
    return 1


def measure(args: argparse.Namespace, ingest) -> int:
    print(f"{args.rate} rows/s in {args.batches} batches/s for {args.seconds} s")
    print("linger s | rows | commits | files | mean file KiB | wait p50 s | wait p99 s")
    per_batch = max(1, args.rate // args.batches)
    ok = True
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary).resolve()
        server = Server(args.server, root)
        try:
            for linger in args.linger:
                name = f"t{linger:g}".replace(".", "_")
                path = root / "data" / name
                create(server, name, path)
                sent: list[tuple[int, float]] = []
                waits: list[float] = []
                done = threading.Event()
                with ingest.open_stream(
                    f"grpc://{server.address}",
                    table=name,
                    stream_id="measure",
                    schema=SCHEMA,
                    token=server.token,
                    linger=linger,
                ) as stream:

                    def watch(stream=stream, sent=sent, waits=waits, done=done) -> None:
                        seen = 0
                        while True:
                            last_look = done.is_set()
                            held = stream.committed
                            now = time.monotonic()
                            while held is not None and seen < len(sent) and sent[seen][0] <= held:
                                waits.append(now - sent[seen][1])
                                seen += 1
                            if last_look:
                                return
                            time.sleep(0.01)

                    watcher = threading.Thread(target=watch)
                    watcher.start()
                    try:
                        start = time.monotonic()
                        following = 0
                        for tick in range(int(args.seconds * args.batches)):
                            time.sleep(max(0.0, start + tick / args.batches - time.monotonic()))
                            rows = batch(following, per_batch)
                            following += per_batch
                            sent.append((following - 1, time.monotonic()))
                            stream.append(rows, following - 1)
                        behind = time.monotonic() - start - args.seconds
                        stream.flush()
                    finally:
                        done.set()
                        watcher.join()
                total = server.sql(f"SELECT count(*) FROM {name}")[0][0]
                ok &= total == following
                commits = sum(1 for _ in (path / "_delta_log").glob("*.json")) - 1  # without the CREATE
                sizes = [f.stat().st_size for f in path.rglob("*.parquet") if "_delta_log" not in f.parts]
                p99 = statistics.quantiles(waits, n=100)[98]
                mean = statistics.mean(sizes) / 1024
                print(
                    f"{linger:g} | {total} | {commits} | {len(sizes)} | {mean:.0f} | "
                    f"{statistics.median(waits):.2f} | {p99:.2f}",
                    flush=True,
                )
                if total != following:
                    print(f"  expected {following} rows")
                if behind > 0.5:
                    print(f"  the producer fell {behind:.1f} s behind its rate")
        finally:
            server.kill()
    return 0 if ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", type=Path, required=True, help="the krishiv binary")
    commands = parser.add_subparsers(dest="command", required=True)
    checking = commands.add_parser("check")
    checking.add_argument("--kills", type=int, default=8)
    checking.add_argument("--seed", type=int)
    checking.set_defaults(run=check)
    measuring = commands.add_parser("measure")
    measuring.add_argument("--linger", type=float, nargs="+", default=[1.0, 5.0, 30.0])
    measuring.add_argument("--seconds", type=float, default=90.0)
    measuring.add_argument("--rate", type=int, default=20_000, help="rows per second")
    measuring.add_argument("--batches", type=int, default=20, help="batches per second")
    measuring.set_defaults(run=measure)
    args = parser.parse_args()
    return args.run(args, ingest_module())


if __name__ == "__main__":
    sys.exit(main())
