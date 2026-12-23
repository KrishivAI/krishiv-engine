# SPDX-License-Identifier: Apache-2.0
"""Writes the Excel reader's fixtures with real spreadsheet writers.

`people.xls` comes from xlwt (BIFF8, as Excel 97-2003 writes it) and
`people.xlsx` from openpyxl, so the reader is tested on files it did not
write itself. Both hold the same cells:

  sheet "People": a header row, then four rows of an int, a string, a
  double, a date, a date-time, a boolean and a number stored as text, with
  empty cells;
  sheet "Totals": two header rows (`Q1`/`Q2` over `sales`/`cost`) and two
  rows of numbers starting at B3.

Run from this directory:

  uv run --no-project --python 3.12 --with xlwt==1.3.0 --with openpyxl==3.1.5 \
      python gen_excel_fixtures.py
"""

import datetime as dt

import openpyxl
import xlwt

HEADER = ["id", "name", "amount", "day", "at", "ok", "code"]
ROWS = [
    [1, "ada", 1.5, dt.date(2024, 1, 2), dt.datetime(2024, 1, 2, 3, 4, 5), True, "007"],
    [2, None, 2.25, dt.date(1999, 12, 31), dt.datetime(1999, 12, 31, 23, 59, 59), False, "042"],
    [3, "grace", None, None, None, None, None],
    [4, "lin", -7.0, dt.date(1900, 3, 1), dt.datetime(2000, 2, 29, 12, 0, 0), True, "x1"],
]
TOTALS_HEADER = [["Q1", "Q1", "Q2"], ["sales", "cost", "sales"]]
TOTALS = [[10, 4, 12], [20, 8, 24]]


def xls():
    book = xlwt.Workbook()
    date_style = xlwt.easyxf(num_format_str="yyyy-mm-dd")
    stamp_style = xlwt.easyxf(num_format_str="yyyy-mm-dd hh:mm:ss")
    text_style = xlwt.easyxf(num_format_str="@")
    people = book.add_sheet("People")
    for c, name in enumerate(HEADER):
        people.write(0, c, name)
    for r, row in enumerate(ROWS, start=1):
        for c, v in enumerate(row):
            if v is None:
                continue
            if isinstance(v, dt.datetime):
                people.write(r, c, v, stamp_style)
            elif isinstance(v, dt.date):
                people.write(r, c, v, date_style)
            elif c == 6:
                people.write(r, c, v, text_style)
            else:
                people.write(r, c, v)
    totals = book.add_sheet("Totals")
    for r, row in enumerate(TOTALS_HEADER + TOTALS, start=2):
        for c, v in enumerate(row, start=1):
            totals.write(r, c, v)
    book.save("people.xls")


def xlsx():
    book = openpyxl.Workbook()
    people = book.active
    people.title = "People"
    people.append(HEADER)
    for row in ROWS:
        people.append(row)
    for r in range(2, len(ROWS) + 2):
        people.cell(r, 4).number_format = "yyyy-mm-dd"
        people.cell(r, 5).number_format = "yyyy-mm-dd hh:mm:ss"
        people.cell(r, 7).number_format = "@"
    totals = book.create_sheet("Totals")
    for r, row in enumerate(TOTALS_HEADER + TOTALS, start=3):
        for c, v in enumerate(row, start=2):
            totals.cell(r, c, v)
    book.save("people.xlsx")


xls()
xlsx()
