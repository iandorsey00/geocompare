"""Serve an isolated, synthetic dataset for the local browser smoke test."""

import argparse
import os
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory

import uvicorn
from test_geovector import _base_row, _medians, _standard_deviations

from geocompare.interfaces.api import create_app
from geocompare.models.demographic_profile import DemographicProfile
from geocompare.models.geovector import GeoVector
from geocompare.repository.sqlite_repository import SQLiteRepository


def build_fixture(path: Path) -> None:
    """Use fictional cities, not the developer's local data or real estimates."""
    profiles = []
    vectors = []
    for index, label in enumerate(("Alpha", "Beta", "Gamma"), start=1):
        row = defaultdict(lambda: "0", _base_row())
        row.update(
            NAME=f"Demo {label} city, California",
            GEOID=f"1600000US069999{index}",
            STUSAB="ca",
            B01003_1=str(10000 * index),
            INTPTLAT=str(35 + index),
            INTPTLONG=str(-120 + index),
            B01002_1="38",
            B17001_1=str(10000 * index),
            B19013_1=str(60000 + 10000 * index),
            B19113_1=str(70000 + 10000 * index),
            B19301_1=str(40000 + 5000 * index),
            B25077_1="300000",
            B25058_1="1500",
            B11001_1="3800",
            B23025_3="5000",
            B23025_5="250",
            B17001_2="1000",
        )
        profiles.append(DemographicProfile(row))
        vectors.append(GeoVector(row, _medians(), _standard_deviations()))

    SQLiteRepository(path).save_data_products(
        {
            "demographicprofiles": profiles,
            "geovectors": vectors,
            "dataset_provenance": {"kind": "synthetic"},
        }
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="geocompare-browser-") as directory:
        database = Path(directory) / "fixture.sqlite"
        build_fixture(database)
        os.environ["GEOCOMPARE_SQLITE_PATH"] = str(database)
        uvicorn.run(create_app(), host="127.0.0.1", port=args.port)
