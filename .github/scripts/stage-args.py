# SPDX-License-Identifier: Apache-2.0
"""The `cargo nextest run` target arguments of one stage of ci.yml's staged test run.

Usage: stage-args.py STAGE META FEATURES [SCOPE]

STAGE is `units` (the library and binary unit tests) or a letter range such as `a-c` (the integration tests whose
name starts with one of those letters). META is `cargo metadata --format-version 1` output; SCOPE is the `-p` list
of a scoped run (empty: the workspace) and FEATURES the `cargo tree -e normal,build,dev --prefix none -f '{p}|{f}'`
output for that selection. Prints the arguments, or nothing when the stage has no target in scope: cargo refuses
`--lib` when no selected package has a library (krishiv-cli has binaries only) and a `--test` name whose
`required-features` are off. Fails when two members share a test name and only one has its features on.
"""

import json
import re
import sys

# Target kinds that `--lib` selects; `bin`, `test`, `bench`, `example` and `custom-build` are the others.
LIB_KINDS = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}


def stage_args(stage: str, meta: dict, tree_lines: list[str], scope: str) -> str:
    members = [p for p in meta["packages"] if p["id"] in meta["workspace_members"]]
    if scope:
        # `name vX.Y.Z (/path)|f1,f2` per package of the selection's resolve (` (*)` marks a repeat, and a
        # proc-macro prints `name vX.Y.Z (proc-macro) (/path)`); a workspace member is the one whose manifest
        # directory is in the parentheses.
        names_in = set(scope.split()) - {"-p"}
        feats: dict[tuple[str, str], set[str]] = {}
        for line in tree_lines:
            head, _, f = line.rstrip("\n").removesuffix(" (*)").rpartition("|")
            m = re.match(r"(\S+) v\S+(?: \(proc-macro\))? \((/[^)]*)\)", head)
            if m:
                feats.setdefault((m[1], m[2]), set()).update(x for x in f.split(",") if x)

        def on(p: dict) -> set[str]:
            return feats.get((p["name"], p["manifest_path"].rsplit("/", 1)[0]), set())

        members = [p for p in members if p["name"] in names_in]
    else:
        resolve = {n["id"]: set(n["features"]) for n in meta["resolve"]["nodes"]}

        def on(p: dict) -> set[str]:
            return resolve[p["id"]]

    targets = [(p, t) for p in members for t in p["targets"]]
    if stage == "units":
        flags = []
        if any(LIB_KINDS & set(t["kind"]) for _, t in targets):
            flags.append("--lib")
        if any("bin" in t["kind"] for _, t in targets):
            flags.append("--bins")
        return " ".join(flags)
    # `--test NAME` selects that target in every selected member, so a name two members share is named only
    # when the features of both are on; with one on and one off cargo would refuse the stage, so say why here.
    by_name: dict[str, dict[str, bool]] = {}
    for p, t in targets:
        if "test" in t["kind"] and re.match("[" + stage + "]", t["name"]):
            by_name.setdefault(t["name"], {})[p["name"]] = set(t.get("required-features") or []) <= on(p)
    names = []
    for name, members_on in sorted(by_name.items()):
        if all(members_on.values()):
            names.append(name)
        elif any(members_on.values()):
            sides = ", ".join(f"{m} ({'on' if v else 'off'})" for m, v in sorted(members_on.items()))
            raise SystemExit(
                f"stage-args: test target `{name}` is in {sides}: its required-features are on in one member and "
                "off in another, and cargo cannot name one of them; rename one of the targets"
            )
    return " ".join("--test " + n for n in names)


def main() -> None:
    stage, meta_path, tree_path = sys.argv[1], sys.argv[2], sys.argv[3]
    scope = sys.argv[4] if len(sys.argv) > 4 else ""
    with open(meta_path) as f:
        meta = json.load(f)
    with open(tree_path) as f:
        tree_lines = f.readlines()
    print(stage_args(stage, meta, tree_lines, scope))


if __name__ == "__main__":
    main()
