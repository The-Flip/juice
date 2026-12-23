"""`airtap` must not import `juice` — an invariant, not a convention.

Like `tap`, airtap is meant to deploy to an edge box (bumper) and its only
coupling to juice is the small JSON body it POSTs, duplicated on the server side
rather than shared. A shortcut into `juice.*` would make that contract a fiction.
"""

from __future__ import annotations

import ast
import pathlib

import pytest

PKG = pathlib.Path(__file__).resolve().parents[2] / "airtap"


def _modules():
    return sorted(PKG.glob("*.py"))


def test_the_package_is_where_we_think_it_is():
    names = {p.name for p in _modules()}
    assert {"collector.py", "device.py", "uplink.py", "buffer.py", "cli.py"} <= names


@pytest.mark.parametrize("path", _modules(), ids=lambda p: p.name)
def test_no_module_imports_juice(path):
    tree = ast.parse(path.read_text())
    offenders = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            offenders += [a.name for a in node.names if a.name.split(".")[0] == "juice"]
        elif isinstance(node, ast.ImportFrom) and node.module:
            if node.module.split(".")[0] == "juice":
                offenders.append(node.module)
    assert not offenders, f"{path.name} imports {offenders}"


def test_cli_help_runs():
    """`airtap --help` must work without touching a device or juice."""
    import subprocess
    import sys

    out = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "airtap.cli", "--help"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert out.returncode == 0
    assert "run" in out.stdout and "probe" in out.stdout
