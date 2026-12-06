"""Verify that the separately built components advertise one product version."""

import json
import subprocess
import sys
from importlib.metadata import distribution
from pathlib import Path

import pytest

from geocompare import __version__


def test_web_and_python_release_versions_match():
    # Read source manifests rather than relying on a locally cached Node build.
    web = Path(__file__).resolve().parents[1] / "web"
    package = json.loads((web / "package.json").read_text())
    lockfile = json.loads((web / "package-lock.json").read_text())

    assert package["version"] == __version__
    assert lockfile["version"] == __version__
    assert lockfile["packages"][""]["version"] == __version__


def test_installed_console_commands():
    # Inspect installed metadata so stale or accidentally retained aliases fail.
    scripts = {
        entry.name: entry.value
        for entry in distribution("geocompare").entry_points
        if entry.group == "console_scripts"
    }
    assert scripts == {
        "geoexplore": "geocompare.interfaces.cli:main",
        "geoexplore-gui": "geocompare.interfaces.gui:main",
        "geoexplore-api": "geocompare.interfaces.api:main",
    }


@pytest.mark.parametrize("arguments", [["--help"], ["query", "--help"], ["export", "--help"]])
def test_cli_help_uses_new_command(arguments):
    result = subprocess.run(
        [sys.executable, "-m", "geocompare.interfaces.cli", *arguments],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "usage: geoexplore" in result.stdout
    assert "geocompare" not in result.stdout


def test_cli_version_uses_new_command():
    result = subprocess.run(
        [sys.executable, "-m", "geocompare.interfaces.cli", "--version"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout.strip() == f"geoexplore {__version__}"
