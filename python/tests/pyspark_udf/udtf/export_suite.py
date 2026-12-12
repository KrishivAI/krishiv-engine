# SPDX-License-Identifier: Apache-2.0
"""The pickled form of ``suite_udtfs.py``, for the replay of Spark's ``udtf/udtf.sql`` on the server's worker pool
(``crates/krishiv-udf-pool/tests/udtf_goldens.rs``).

Each class is defined in a namespace named ``__main__``, so ``cloudpickle`` pickles it by value, as Spark's
``createPythonUDTF`` does. The export is committed as ``crates/krishiv-udf-pool/tests/goldens/udtf_suite.json.gz``.
Regenerate it after a change to ``suite_udtfs.py`` or this file (the replay compares their SHA-256 with the ones
recorded) with a full PySpark 4.2.0 on the workers' CPython minor version, from the repository root::

    $PYSPARK_PYTHON python/tests/pyspark_udf/udtf/export_suite.py \
        crates/krishiv-udf-pool/tests/goldens/udtf_suite.json.gz
"""

from __future__ import annotations

import gzip
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent))


def main() -> None:
    import pyspark
    from pyspark import cloudpickle

    from pyspark_udf.udtf.export_cases import _return_type
    from pyspark_udf.udtf.suite_udtfs import UDTFS

    udtfs = []
    for name, cls, return_type, source in UDTFS:
        namespace: dict[str, Any] = {"__name__": "__main__"}
        exec(compile(source, f"<{cls}>", "exec"), namespace)
        udtfs.append(
            {
                "name": name,
                "eval_type": 300,  # ``PythonEvalType.SQL_TABLE_UDF``
                "return_type": _return_type(return_type),
                "deterministic": False,
                "command": cloudpickle.dumps(namespace[cls]).hex(),
            }
        )
    committed = {
        "python": f"{sys.version_info[0]}.{sys.version_info[1]}",
        "pyspark": pyspark.__version__,
        "sources": {
            f: hashlib.sha256((HERE / f).read_bytes()).hexdigest() for f in ("suite_udtfs.py", "export_suite.py")
        },
        "udtfs": udtfs,
    }
    text = json.dumps(committed, sort_keys=True, separators=(",", ":")) + "\n"
    Path(sys.argv[1]).write_bytes(gzip.compress(text.encode(), compresslevel=9, mtime=0))


if __name__ == "__main__":
    main()
