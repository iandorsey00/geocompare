"""Verify that the separately built components advertise one product version."""

import json
from pathlib import Path

from geocompare import __version__


def test_web_and_python_release_versions_match():
    # Read source manifests rather than relying on a locally cached Node build.
    web = Path(__file__).resolve().parents[1] / "web"
    package = json.loads((web / "package.json").read_text())
    lockfile = json.loads((web / "package-lock.json").read_text())

    assert package["version"] == __version__
    assert lockfile["version"] == __version__
    assert lockfile["packages"][""]["version"] == __version__
