# SPDX-License-Identifier: Apache-2.0
"""Tests of .github/scripts/rc-version.sh, the version of a release candidate's wheels."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / ".github" / "scripts" / "rc-version.sh"


def workspace_version() -> str:
    text = (ROOT / "Cargo.toml").read_text()
    return text.split("[workspace.package]", 1)[1].split('version = "', 1)[1].split('"', 1)[0]


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """The two real files the script reads and writes, in an empty directory."""
    (tmp_path / "python").mkdir()
    shutil.copy(ROOT / "Cargo.toml", tmp_path / "Cargo.toml")
    shutil.copy(ROOT / "python" / "pyproject.toml", tmp_path / "python" / "pyproject.toml")
    return tmp_path


def run(repo: Path, ref: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "GITHUB_REF": ref}
    return subprocess.run(["bash", str(SCRIPT), *args], cwd=repo, env=env, capture_output=True, text=True, check=False)


def pyproject(repo: Path) -> str:
    return (repo / "python" / "pyproject.toml").read_text()


@pytest.mark.parametrize("suffix", ["rc2", "rc.2"])
def test_a_candidate_tag_sets_the_pep440_version(repo: Path, suffix: str) -> None:
    before = pyproject(repo)
    version = workspace_version()
    done = run(repo, f"refs/tags/v{version}-{suffix}")
    assert done.returncode == 0, done.stderr
    assert pyproject(repo) == before.replace('dynamic = ["version"]', f'version = "{version}rc2"')
    assert pyproject(repo) != before


@pytest.mark.parametrize(
    "ref",
    [
        "refs/heads/main",
        "refs/tags/v{v}",
        "refs/tags/v{v}-publish2",
        "refs/tags/v{v}-rc",
        "refs/heads/v{v}-rc1",
        "refs/pull/1/merge",
    ],
)
def test_other_refs_keep_the_cargo_version(repo: Path, ref: str) -> None:
    before = pyproject(repo)
    ref = ref.format(v=workspace_version())
    done = run(repo, ref)
    assert done.returncode == 0, done.stderr
    assert pyproject(repo) == before
    required = run(repo, ref, "--require")
    assert required.returncode == 1
    assert "not a release-candidate tag" in required.stderr


def test_require_accepts_a_candidate_and_changes_nothing(repo: Path) -> None:
    before = pyproject(repo)
    done = run(repo, f"refs/tags/v{workspace_version()}-rc1", "--require")
    assert done.returncode == 0, done.stderr
    assert pyproject(repo) == before


@pytest.mark.parametrize("args", [[], ["--require"]])
def test_a_tag_of_another_version_is_refused(repo: Path, args: list[str]) -> None:
    before = pyproject(repo)
    done = run(repo, "refs/tags/v999.0.0-rc1", *args)
    assert done.returncode == 1
    assert "workspace version" in done.stderr
    assert pyproject(repo) == before


def test_a_pyproject_without_the_dynamic_line_is_refused(repo: Path) -> None:
    (repo / "python" / "pyproject.toml").write_text('[project]\nname = "krishiv"\n')
    done = run(repo, f"refs/tags/v{workspace_version()}-rc1")
    assert done.returncode == 1
    assert "line to replace" in done.stderr
