# SPDX-License-Identifier: Apache-2.0
"""`trc run` keeps the first engine's measurements on a fresh data root."""

import json

from krishiv_bench import trc


def test_run_writes_results_under_a_fresh_data_root(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    root = trc.data_dir(10)
    root.mkdir(parents=True)
    (root / "_DONE").touch()
    monkeypatch.setattr(trc, "run_engine", lambda *args: {"status": "ok", "answer_rows": []})

    assert trc.main(["run", "--rows", "10", "--engines", "duckdb"]) == 0

    (result,) = (tmp_path / "results").glob("*_trc_10.json")
    assert json.loads(result.read_text())["engines"]["duckdb"]["status"] == "ok"
