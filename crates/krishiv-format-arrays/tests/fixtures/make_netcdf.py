# SPDX-License-Identifier: Apache-2.0
"""Writes one netCDF4 file; `make_hdf5.py` runs this."""

import sys
from pathlib import Path

import netCDF4
import numpy as np

TEXT = ["", "a", "zwölf", "日本", "long " * 20]


def netcdf(path: Path) -> None:
    with netCDF4.Dataset(path, "w") as f:
        f.createDimension("time", None)
        f.createDimension("x", 5)
        f.createVariable("time", "f8", ("time",))[:] = np.arange(3) * 0.5
        values = f.createVariable("group/t2m", "i2", ("time", "x"), zlib=True, shuffle=True, fill_value=-999)
        values[:] = np.arange(15).reshape(3, 5)
        f.createVariable("name", str, ("x",))[:] = np.array(TEXT, dtype=object)


netcdf(Path(sys.argv[1]))
