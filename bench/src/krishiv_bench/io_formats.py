# SPDX-License-Identifier: Apache-2.0
"""The neutral writers and readers of ``io_data``'s Excel and protobuf inputs.

Excel: a minimal workbook written with the standard library (inline strings, one sheet). Protobuf: Parquet with one
binary column ``value``, each value a message ``io.Row`` serialized by the protobuf library.
"""

from __future__ import annotations

import datetime
import datetime as dt
import re
import xml.etree.ElementTree as ET
import zipfile
from functools import cache
from pathlib import Path
from xml.sax.saxutils import escape

import pyarrow as pa
import pyarrow.parquet as papq

EXCEL_MAX_ROWS = 1_048_575  # a sheet's rows, less the header
MESSAGE = "io.Row"
_NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PKG = "http://schemas.openxmlformats.org/package/2006"
_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml"


def _cell(column: str, row: int, value) -> str:
    ref = f"{column}{row}"
    if value is None:
        return ""
    if isinstance(value, (int, float)):
        return f'<c r="{ref}"><v>{value!r}</v></c>'
    return f'<c r="{ref}" t="inlineStr"><is><t xml:space="preserve">{escape(str(value))}</t></is></c>'


def write_xlsx(table: pa.Table, path: Path) -> None:
    """``table`` as one sheet with a header row. Dates are written as ``yyyy-mm-dd`` text."""
    if table.num_rows > EXCEL_MAX_ROWS:
        raise SystemExit(f"a sheet holds at most {EXCEL_MAX_ROWS} rows: leave excel out of --formats")
    columns = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"[: table.num_columns]
    parts = {
        "[Content_Types].xml": f'<Types xmlns="{_PKG}/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        f'<Override PartName="/xl/workbook.xml" ContentType="{_TYPE}.sheet.main+xml"/>'
        f'<Override PartName="/xl/worksheets/sheet1.xml" ContentType="{_TYPE}.worksheet+xml"/></Types>',
        "_rels/.rels": f'<Relationships xmlns="{_PKG}/relationships">'
        f'<Relationship Id="rId1" Type="{_REL}/officeDocument" Target="xl/workbook.xml"/></Relationships>',
        "xl/workbook.xml": f'<workbook xmlns="{_NS}" xmlns:r="{_REL}">'
        '<sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>',
        "xl/_rels/workbook.xml.rels": f'<Relationships xmlns="{_PKG}/relationships">'
        f'<Relationship Id="rId1" Type="{_REL}/worksheet" Target="worksheets/sheet1.xml"/></Relationships>',
    }
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, xml in parts.items():
            z.writestr(name, xml)
        with z.open("xl/worksheets/sheet1.xml", "w", force_zip64=True) as sheet:
            sheet.write(f'<worksheet xmlns="{_NS}"><sheetData>'.encode())
            header = table.column_names
            rows = zip(*(column.to_pylist() for column in table.columns), strict=True)
            for number, values in enumerate([header, *rows], 1):
                cells = "".join(_cell(c, number, v) for c, v in zip(columns, values, strict=True))
                sheet.write(f'<row r="{number}">{cells}</row>'.encode())
            sheet.write(b"</sheetData></worksheet>")


def _date_text(value: str | None) -> str | None:
    if value is None or not value.isdigit():
        return value
    # day 0 of the 1900 date system, for the dates after its false 29 February 1900
    return (datetime.date(1899, 12, 30) + datetime.timedelta(days=int(value))).isoformat()


def read_xlsx(path: Path, schema: pa.Schema) -> pa.Table:
    """A workbook of ``write_xlsx``, or one an engine wrote, back as ``schema``. A date cell of an engine holds Excel's
    day number. Rows past a sheet's limit are on further sheets, each with the header again."""
    with zipfile.ZipFile(path) as z:
        names = [n for n in z.namelist() if re.fullmatch(r"xl/worksheets/sheet\d+\.xml", n)]
        names.sort(key=lambda n: int(re.sub(r"\D", "", n)))
        sheets = [ET.fromstring(z.read(n)) for n in names]
        shared = []  # the strings an engine keeps once, which its cells name by their number
        if "xl/sharedStrings.xml" in z.namelist():
            items = ET.fromstring(z.read("xl/sharedStrings.xml")).iter(f"{{{_NS}}}si")
            shared = ["".join(item.itertext()) for item in items]
    rows = []
    for sheet in sheets:
        found = []
        for row in sheet.iter(f"{{{_NS}}}row"):
            cells = {}
            for c in row:
                text = "".join(c.itertext())
                cells[c.get("r", "").rstrip("0123456789")] = shared[int(text)] if c.get("t") == "s" else text
            found.append([cells.get(column) for column in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"[: len(schema.names)]])
        if not found or found[0] != schema.names:
            raise ValueError(f"the header of a sheet of {path.name} is {found[:1]}, not {schema.names}")
        rows += found[1:]
    columns = []
    for i, field in enumerate(schema):
        values = [r[i] for r in rows]
        if pa.types.is_date(field.type):
            values = [_date_text(v) for v in values]
        columns.append(pa.array(values, pa.string()))
    return pa.table(columns, names=schema.names).cast(schema)


# The fields of io.Row: name, protobuf type. All proto2 optional, so an unset field reads as NULL.
_FIELDS = (
    ("id", "TYPE_INT64"),
    ("category", "TYPE_STRING"),
    ("amount", "TYPE_DOUBLE"),
    ("qty", "TYPE_INT32"),
    ("day", "TYPE_STRING"),
    ("note", "TYPE_STRING"),
)


@cache
def descriptor() -> bytes:
    """The serialized ``FileDescriptorSet`` of ``io.Row``."""
    from google.protobuf import descriptor_pb2

    fields = descriptor_pb2.FieldDescriptorProto  # ty: ignore[unresolved-attribute]
    files = descriptor_pb2.FileDescriptorSet()  # ty: ignore[unresolved-attribute]
    file = files.file.add(name="io_row.proto", package="io", syntax="proto2")
    message = file.message_type.add(name="Row")
    for number, (name, kind) in enumerate(_FIELDS, 1):
        message.field.add(name=name, number=number, type=getattr(fields, kind), label=fields.LABEL_OPTIONAL)
    return files.SerializeToString()


def _message_class():
    from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

    pool = descriptor_pool.DescriptorPool()  # ty: ignore[possibly-missing-implicit-call]
    sets = descriptor_pb2.FileDescriptorSet  # ty: ignore[unresolved-attribute]
    for file in sets.FromString(descriptor()).file:
        pool.Add(file)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName(MESSAGE))


def write_protobuf(table: pa.Table, path: Path) -> None:
    row_class = _message_class()
    values = [
        row_class(
            **{k: str(v) if isinstance(v, dt.date) else v for k, v in row.items() if v is not None}
        ).SerializeToString()
        for row in table.to_pylist()
    ]
    papq.write_table(pa.table({"value": pa.array(values, pa.binary())}), path)


def read_protobuf(path: Path, schema: pa.Schema) -> pa.Table:
    row_class = _message_class()
    records = []
    for value in papq.read_table(path, columns=["value"])["value"].to_pylist():
        message = row_class.FromString(value)
        records.append({name: getattr(message, name) if message.HasField(name) else None for name in schema.names})
    columns = [
        pa.array([r[f.name] for r in records], pa.string() if pa.types.is_date(f.type) else f.type) for f in schema
    ]
    return pa.table(columns, names=schema.names).cast(schema)
