#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Write the seed corpus of the `hive_text_read` fuzz target.

Each data file of `tests/fixtures/spark-4.2.0/hive-text.json`, behind the byte that picks the serde: 1
for OpenCSVSerde, 0 for LazySimpleSerDe, and 4 more for one whose table has `escape.delim`.

Usage (from repo root): `python3 tests/scripts/fuzz_seed_hive_text.py fuzz/corpus/hive_text_read`
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path


def main() -> None:
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "spark-4.2.0" / "hive-text.json"
    cases = json.loads(fixture.read_text(encoding="utf-8"))["cases"]
    for case in cases.values():
        if case.get("serde", "").endswith("OpenCSVSerde"):
            pick = 1
        else:
            pick = 4 if "escape.delim" in case.get("serde_parameters", {}) else 0
        for text in case["files"].values():
            if isinstance(text, str):
                seed = bytes([pick]) + text.encode("utf-8")
                (out / hashlib.sha256(seed).hexdigest()[:16]).write_bytes(seed)


if __name__ == "__main__":
    main()
