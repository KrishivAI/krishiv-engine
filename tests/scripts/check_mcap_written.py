# SPDX-License-Identifier: Apache-2.0
"""Check that the MCAP files krishiv writes open in the MCAP library, CLI and Rerun.

The nightly `mcap-interop` job runs this. By hand, with the `mcap` CLI on PATH,
write the files, then check them (from the repository root):

    KRISHIV_MCAP_DUMP=$D cargo test -p krishiv-io --lib \\
        dump_written_files_for_readers -- --ignored
    uv run --no-project --python 3.12 --with mcap==1.7.0 \\
        --with mcap-protobuf-support==0.6.0 --with rerun-sdk==0.47.0 \\
        python tests/scripts/check_mcap_written.py $D
"""

import subprocess
import sys
from collections import Counter
from pathlib import Path

from mcap.reader import make_reader  # ty: ignore[unresolved-import]  # the script's own uv env
from mcap_protobuf.decoder import DecoderFactory  # ty: ignore[unresolved-import]  # the script's own uv env


def check(ok: bool, what: str) -> None:
    if not ok:
        sys.exit(f"FAIL: {what}")


def check_envelope(path: Path) -> None:
    """The 40 messages of the robot fixture in `mcap/tests/build.rs`."""
    with path.open("rb") as f:
        messages = list(make_reader(f, validate_crcs=True).iter_messages())
    check(len(messages) == 40, f"{path.name}: {len(messages)} messages")
    for i, (schema, channel, m) in enumerate(messages):
        topic = "/imu" if i % 2 == 0 else "/gps" if i < 20 else "/cam"
        name = {"/imu": "Imu", "/gps": "Fix", "/cam": None}[topic]
        got = (channel.topic, schema.name if schema else None)
        check(got == (topic, name), f"{path.name}: message {i} on {got}")
        got = (m.sequence, m.log_time, m.publish_time, m.data)
        want = (i, 1000 + i * 10, 900 + i * 10, b'{"i":%d}' % i)
        check(got == want, f"{path.name}: message {i} is {got}")
    topics = Counter(channel.topic for _, channel, _ in messages)
    check(topics == {"/imu": 20, "/gps": 10, "/cam": 10}, f"{path.name}: {topics}")


def check_typed(path: Path) -> None:
    """The two rows of `message()` in `mcap/tests/write_typed.rs`."""
    with path.open("rb") as f:
        reader = make_reader(f, validate_crcs=True, decoder_factories=[DecoderFactory()])
        first, second = [d.decoded_message for d in reader.iter_decoded_messages()]
    check(
        (first.HasField("n"), first.n, first.HasField("s"), first.s) == (True, 0, True, ""),
        f"{path.name}: zero values: {first}",
    )
    check(list(first.ints) == [] and dict(first.tags) == {"k": 0}, f"{path.name}: {first}")
    check(not second.HasField("n") and not second.HasField("s"), f"{path.name}: {second}")
    check(list(second.ints) == [0, 2] and dict(second.tags) == {}, f"{path.name}: {second}")


def run(*args: str) -> str:
    done = subprocess.run(args, capture_output=True, text=True, check=False)
    check(done.returncode == 0, f"{' '.join(args)}: {done.stdout}{done.stderr}")
    return done.stdout


def check_rerun(path: Path) -> None:
    rrd = path.with_suffix(".rrd")
    run("rerun", "mcap", "convert", str(path), "-o", str(rrd))
    run("rerun", "rrd", "verify", str(rrd))
    if path.stem == "typed":
        # Rerun decoded the Protobuf payloads with the descriptor in the file.
        check("krishiv.Message:message" in run("rerun", "rrd", "print", str(rrd)), "typed: not decoded")


def main() -> None:
    directory = Path(sys.argv[1])
    for name in ("envelope-zstd", "envelope-none", "typed"):
        path = directory / f"{name}.mcap"
        (check_typed if name == "typed" else check_envelope)(path)
        run("mcap", "doctor", str(path))
        check_rerun(path)
        print(f"ok: {path.name}")


if __name__ == "__main__":
    main()
