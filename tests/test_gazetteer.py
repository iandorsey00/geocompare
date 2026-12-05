"""Real Gazetteer header shapes from 2024 and modern GEOIDFQ-era files."""

import pytest

from geocompare.database.gazetteer import (
    GAZETTEER_COLUMNS,
    index_acs_geoids,
    normalize_gazetteer_rows,
)

AREA_HEADER = ["ALAND", "AWATER", "ALAND_SQMI", "AWATER_SQMI", "INTPTLAT", "INTPTLONG"]
AREA_VALUES = ["9825303", "28435", "3.794", "0.011", "32.4819731", "-86.4915648"]


@pytest.mark.parametrize(
    "sumlevel,header,values,expected_id",
    [
        ("040", ["USPS", "GEOID", "NAME"], ["AL", "01", "Alabama"], "0400000US01"),
        (
            "050",
            ["USPS", "GEOID", "ANSICODE", "NAME"],
            ["AL", "01001", "00161526", "Autauga County"],
            "0500000US01001",
        ),
        ("140", ["USPS", "GEOID"], ["AL", "01001020100"], "1400000US01001020100"),
        (
            "160",
            ["USPS", "GEOID", "ANSICODE", "NAME", "LSAD", "FUNCSTAT"],
            ["AL", "0100100", "02582661", "Abanda CDP", "57", "S"],
            "1600000US0100100",
        ),
        (
            "310",
            ["CSAFP", "GEOID", "NAME", "CBSA_TYPE"],
            ["101", "10180", "Example", "1"],
            "310M700US10180",
        ),
        ("400", ["GEOID", "NAME", "UATYPE"], ["00037", "Example", ""], "400C200US00037"),
        ("860", ["GEOID"], ["00601"], "860Z200US00601"),
    ],
)
def test_legacy_gazetteer_layouts(sumlevel, header, values, expected_id):
    acs_index = index_acs_geoids([(sumlevel, expected_id)])
    rows = normalize_gazetteer_rows(
        [header + AREA_HEADER, values + AREA_VALUES], sumlevel, acs_index
    )
    record = dict(zip(GAZETTEER_COLUMNS, rows[0]))
    assert record["GEOID"] == expected_id
    assert record["GEOIDFQ"] == expected_id
    assert [record[key] for key in AREA_HEADER] == AREA_VALUES


def test_prefer_whole_state_not_census_component():
    acs_index = index_acs_geoids([("040", "0400000US01"), ("040", "04000A0US01")])
    rows = normalize_gazetteer_rows(
        [["USPS", "GEOID", "NAME"] + AREA_HEADER, ["AL", "01", "Alabama"] + AREA_VALUES],
        "040",
        acs_index,
    )
    assert rows[0][1] == "0400000US01"


def test_reordered_modern_header_preserves_fields():
    rows = normalize_gazetteer_rows(
        [
            ["GEOIDFQ", "NAME", "GEOID", "USPS"] + AREA_HEADER,
            ["0500000US01001", "Autauga County", "01001", "AL"] + AREA_VALUES,
        ],
        "050",
    )
    assert dict(zip(GAZETTEER_COLUMNS, rows[0]))["NAME"] == "Autauga County"
    assert rows[0][1] == "0500000US01001"
    assert rows[0][9] == "3.794"


def test_state_components_are_never_used_as_whole_states():
    index = index_acs_geoids([("040", "04000A0US01")])
    rows = normalize_gazetteer_rows(
        [["USPS", "GEOID", "NAME"] + AREA_HEADER, ["AL", "01", "Alabama"] + AREA_VALUES],
        "040",
        index,
    )
    assert rows[0][1] == "0400000US01"
