# SPDX-License-Identifier: Apache-2.0
"""Rewrites bionic's libm/x86_64/s_{sin,cos,tan}.S for Rust's global_asm!.

Usage: port_intel_trig.py <dir with orig_{sin,cos,tan}.S> <out dir>, where orig_<fn>.S is
`git show b7ec7cac7d:libm/x86_64/s_<fn>.S` of https://android.googlesource.com/platform/bionic.
"""

import re
import sys
from pathlib import Path

srcdir, outdir = sys.argv[1], sys.argv[2]
REV = "b7ec7cac7d48f314e5a49d727f97e23c34f9a88c"
for fn in ("sin", "cos", "tan"):
    text = Path(srcdir, f"orig_{fn}.S").read_text()
    lic = re.search(r"/\*.*?\*/", text, re.S)
    assert lic, fn
    body = text[lic.end() :]
    body = re.sub(r"/\*.*?\*/", "", body, flags=re.S)
    body = re.sub(r"//[^\n]*", "", body)
    data = re.search(r"^\s*\.data\b", body, re.M)
    assert data, fn
    body = body[: data.start()]
    labels = re.findall(r"^([A-Za-z_.][\w.]*):", body, re.M)
    tags = [x for x in labels if x.startswith("..___tag_value")]
    for t in tags:
        body = re.sub(rf"^{re.escape(t)}:[^\n]*\n", "", body, flags=re.M)
        assert t not in body, t
    out = []
    for line in body.splitlines():
        s = line.strip()
        if not s or s.startswith(("#include", ".type", ".size", ".section", "END(")):
            continue
        if s.startswith("ENTRY("):
            out += [
                "\t.text",
                "\t.p2align 4",
                f"\t.globl krishiv_intel_{fn}",
                f"\t.globl _krishiv_intel_{fn}",
                f"krishiv_intel_{fn}:",
                f"_krishiv_intel_{fn}:",
            ]
            continue
        m = re.fullmatch(r"\.align\s+(\d+)", s)
        if m:
            out.append(f"\t.p2align {int(m[1]).bit_length() - 1}")
            continue
        out.append(line.rstrip())
    code = "\n".join(out) + "\n"
    names = sorted(set(labels) - set(tags), key=len, reverse=True)
    rx = re.compile(r"(?<![\w.%$])(" + "|".join(map(re.escape, names)) + r")(?![\w.])")
    code = rx.sub(lambda m, fn=fn: f".Lkrishiv_{fn}_{m[1].lstrip('.')}", code)
    head = (
        "/* SPDX-License-Identifier: BSD-3-Clause */\n"
        f"/* Android bionic libm/x86_64/s_{fn}.S at {REV} (Intel LIBM), rewritten by\n"
        "   tests/scripts/math_exact/port_intel_trig.py for Rust's global_asm!: comments\n"
        "   and ELF-only directives removed, labels made unique, tables kept in .text.\n"
        "   The algorithm is described in the upstream file. Do not edit by hand. */\n"
    )
    Path(outdir, f"{fn}.s").write_text(head + lic[0] + "\n" + code)
