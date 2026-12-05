"""Research tables remain complete, reproducible and independent of overlays."""

import sqlite3
from collections import defaultdict

import pytest
from test_geovector import _base_row

from geocompare.models.demographic_profile import DemographicProfile
from geocompare.models.research import public_dataset_metadata, research_value
from geocompare.repository.sqlite_repository import SQLiteRepository
from geocompare.services import research_service


@pytest.fixture
def repository(tmp_path):
    profiles = []
    for index, income in enumerate(("250001", "50000", "-666666666"), start=1):
        row = defaultdict(lambda: "0", _base_row())
        row.update(
            NAME=f"Example {index} city, California",
            GEOID=f"1600000US069999{index}",
            STUSAB="ca",
            B01003_1="1000",
            B19013_1=income,
            B19113_1="80000",
            B19301_1="30000",
        )
        profile = DemographicProfile(row)
        profile.rc["per_capita_income"] = 999999
        profile.name = "Private overlay"
        profiles.append(profile)
    repo = SQLiteRepository(tmp_path / "fixture.sqlite")
    repo.save_data_products(
        {
            "demographicprofiles": profiles,
            "geovectors": [],
            "dataset_provenance": {
                "kind": "acs_5year",
                "acs_end_year": 2024,
                "gazetteer_year": 2024,
                "acs_layout": "table",
                "source_path": "PRIVATE_PATH_PLACEHOLDER",
            },
        }
    )
    return repo


def test_public_snapshot_complete_sorted_and_private_overlay_excluded(repository):
    result = research_service.research_table(
        repository,
        "places",
        "CA",
        "per_capita_income,median_household_income,median_family_income,population_density",
        "median_household_income",
        "desc",
    )
    assert result["complete"] and result["count"] == 3
    assert result["dataset"] == {
        "kind": "acs_5year",
        "acs_start_year": 2020,
        "acs_end_year": 2024,
        "gazetteer_year": 2024,
        "acs_layout": "table",
        "research_available": True,
        "family_income_available": True,
    }
    assert [row["name"] for row in result["rows"]] == [
        f"Example {i} city, California" for i in (1, 2, 3)
    ]
    assert [row["values"]["median_household_income"] for row in result["rows"]] == [
        "250000+",
        50000,
        None,
    ]
    for row in result["rows"]:
        assert row["values"]["per_capita_income"] == 30000
        assert row["values"]["median_family_income"] == 80000
        assert row["values"]["population_density"] == 100
    assert "PRIVATE_PATH_PLACEHOLDER" not in str(result)


def test_scope_validation_and_limit(repository, monkeypatch):
    with pytest.raises(ValueError, match="Choose a state"):
        research_service.research_table(repository, "places", "", "population")
    with pytest.raises(ValueError, match="public Census"):
        research_service.research_table(repository, "places", "CA", "private_metric")
    monkeypatch.setattr(research_service, "MAX_RESEARCH_ROWS", 2)
    with pytest.raises(research_service.ResearchLimitError, match="no partial"):
        research_service.research_table(repository, "places", "CA", "population")


def test_legacy_read_does_not_modify_database(repository):
    with sqlite3.connect(repository.path) as conn:
        conn.execute("DROP TABLE public_dataset_metadata")
        conn.execute("DROP TABLE public_research_rows")
    before = repository.path.read_bytes()
    assert repository.get_public_dataset() == public_dataset_metadata()
    with pytest.raises(research_service.ResearchUnavailableError, match="predates"):
        research_service.research_table(repository, "places", "CA", "population")
    assert repository.path.read_bytes() == before
    assert len(repository.load_data_products()["demographicprofiles"]) == 3


def test_missing_values_and_unrecorded_metadata():
    assert research_value("population", {"population": float("nan")}) is None
    assert research_value("median_family_income", {}) is None
    assert research_value("population_density", {"population": 10, "land_area": 0}) is None
    assert public_dataset_metadata({"kind": []})["kind"] == "unknown"


def test_research_api(repository, monkeypatch):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from geocompare.interfaces import api

    monkeypatch.setattr(
        api, "get_service", lambda: type("Service", (), {"primary_repository": repository})()
    )
    client = TestClient(api.create_app())
    assert client.get("/health").json() == {"status": "ok", "repository": "sqlite"}
    metadata = client.get("/dataset").json()
    assert metadata["dataset"]["acs_end_year"] == 2024
    response = client.get(
        "/research/table", params={"universe": "places", "state": "CA", "metrics": "population"}
    )
    assert response.status_code == 200
    assert response.json()["count"] == 3
    assert (
        client.get(
            "/research/table", params={"universe": "places", "state": "CA", "metrics": "private"}
        ).status_code
        == 400
    )


@pytest.mark.parametrize(
    "field,code,expected",
    [
        ("median_household_income", 2499, "2500-"),
        ("median_family_income", 250001, "250000+"),
        ("median_value", 9999, "10000-"),
        ("median_value", 2000001, "2000000+"),
        ("median_rent", 99, "100-"),
        ("median_rent", 3501, "3500+"),
    ],
)
def test_2024_open_ended_median_estimates(field, code, expected):
    assert research_value(field, {field: code}, 2024) == expected
