from types import SimpleNamespace

import pytest

from geocompare.interfaces.api import (
    _serialize_local_average_row,
    _serialize_profile,
    _serialize_remoteness_row,
)


def _profile(name, official_name, sumlevel="140"):
    return SimpleNamespace(
        name=name,
        canonical_name=official_name,
        sumlevel=sumlevel,
        state="ca",
        geoid="14000US000000",
        counties=["06001"],
        counties_display=["Alameda County"],
        fc={"population": "5,000", "median_household_income": "$100,000"},
    )


def test_serialize_profile_honors_official_labels_for_tracts():
    profile = _profile(
        "4515.05, near Livermore, Alameda County, CA",
        "Census Tract 4515.05, Alameda County, California",
    )

    humanized = _serialize_profile(profile, official_labels=False, include_metrics=False)
    official = _serialize_profile(profile, official_labels=True, include_metrics=False)

    assert humanized["name"] == "4515.05, near Livermore, Alameda County, CA"
    assert official["name"] == "Census Tract 4515.05, Alameda County, California"


def test_serialize_remoteness_row_converts_distance_units():
    candidate = _profile("Candidate", "Official Candidate")
    nearest = _profile("Nearest", "Official Nearest")
    service = SimpleNamespace(
        resolve_data_identifier=lambda data_identifier, sample: {
            "display_store": "fc",
            "key": data_identifier,
            "label": "Median household income",
        }
    )

    row = {"candidate": candidate, "nearest_match": nearest, "distance_miles": 10.0}
    payload = _serialize_remoteness_row(
        service,
        row,
        data_identifier="median_household_income",
        kilometers=True,
    )

    assert payload["distance_miles"] == 10.0
    assert round(payload["distance"], 3) == 16.093
    assert payload["distance_unit"] == "km"


def test_serialize_local_average_row_converts_span_units():
    candidate = _profile("Candidate", "Official Candidate")
    service = SimpleNamespace(
        resolve_data_identifier=lambda data_identifier, sample: {
            "display_store": "fc",
            "key": data_identifier,
            "label": "Median household income",
        }
    )

    row = {"candidate": candidate, "local_average": 123456.0, "neighbor_span_miles": 5.0}
    payload = _serialize_local_average_row(
        service,
        row,
        data_identifier="median_household_income",
        kilometers=False,
    )

    assert payload["local_average"] == 123456.0
    assert payload["neighbor_span"] == 5.0
    assert payload["span_unit"] == "mi"


def test_api_reports_package_version():
    pytest.importorskip("fastapi")
    from geocompare import __version__
    from geocompare.interfaces.api import create_app

    assert create_app().openapi()["info"]["version"] == __version__


def test_profile_map_points_are_valid_public_reference_coordinates():
    profile = _profile("Test place", "Test place")
    profile.rc = {"latitude": 35.4, "longitude": -119.1, "population": 1000}
    assert _serialize_profile(profile, include_metrics=False)["coordinates"] == {
        "latitude": 35.4,
        "longitude": -119.1,
    }
    profile.rc["latitude"] = float("nan")
    assert _serialize_profile(profile)["coordinates"] is None


def test_similarity_explanation_accounts_for_weighted_distance():
    from geocompare.interfaces.api import _serialize_similarity_row

    reference = SimpleNamespace(ws={"app": {"density": 4.0, "rooms": 1.0}})
    other = SimpleNamespace(name="Peer", ws={"app": {"density": 0.0, "rooms": 3.0}})
    reference.distance = lambda profile, mode: 20**0.5
    result = _serialize_similarity_row(reference, other, "app")
    assert result["distance"] == 20**0.5
    assert result["differences"] == [
        {"metric": "density", "share": 0.8},
        {"metric": "rooms", "share": 0.2},
    ]
