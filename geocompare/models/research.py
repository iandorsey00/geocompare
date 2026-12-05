"""Public-data research contract shared by ingestion, persistence and the API.

The whitelist is intentionally small: custom overlay values, private paths,
and arbitrary metric identifiers must never enter a bulk research export.
"""

import math
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ResearchField:
    key: str
    label: str
    unit: str
    source: str


RESEARCH_FIELDS = (
    ResearchField("population", "Population", "people", "ACS B01003_001E"),
    ResearchField("land_area", "Land area", "square miles", "Census Gazetteer"),
    ResearchField(
        "population_density", "Population density", "people per sq mi", "ACS B01003 / Gazetteer"
    ),
    ResearchField("per_capita_income", "Per capita income", "USD", "ACS B19301_001E"),
    ResearchField("median_household_income", "Median household income", "USD", "ACS B19013_001E"),
    ResearchField("median_family_income", "Median family income", "USD", "ACS B19113_001E"),
    ResearchField("median_age", "Median age", "years", "ACS B01002_001E"),
    ResearchField("median_value", "Median home value", "USD", "ACS B25077_001E"),
    ResearchField("median_rent", "Median contract rent", "USD", "ACS B25058_001E"),
)
FIELD_BY_KEY = {field.key: field for field in RESEARCH_FIELDS}
PUBLIC_RESEARCH_KEYS = tuple(key for key in FIELD_BY_KEY if key != "population_density")
RESEARCH_UNIVERSES = {"states": "040", "counties": "050", "places": "160", "tracts": "140"}
MAX_RESEARCH_ROWS = 10000
OPTIONAL_FIELDS = {"median_family_income"}
_MISSING_SENTINELS = {-666666666, -222222222, -333333333, -555555555, -888888888, -999999999}


def public_number(value: Any) -> int | float | None:
    """Handle missing values without inventing zeroes or emitting invalid JSON."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value in _MISSING_SENTINELS:
        return None
    return int(value) if float(value).is_integer() else float(value)


def public_research_snapshot(raw: dict) -> dict:
    """Capture source estimates before any user-supplied overlay can modify them."""
    return {key: public_number(raw[key]) for key in PUBLIC_RESEARCH_KEYS if key in raw}


def public_dataset_metadata(
    provenance: Any = None,
    *,
    research_available: bool = False,
    family_income_available: bool = False,
) -> dict:
    """Return only explicitly permitted provenance fields; never export source paths."""
    source = provenance if isinstance(provenance, dict) else {}

    def valid_year(value):
        try:
            year = int(str(value))
        except (TypeError, ValueError):
            return None
        return year if 1900 <= year <= 2100 else None

    kind = source.get("kind")
    if not isinstance(kind, str) or kind not in {"acs_5year", "synthetic"}:
        kind = "unknown"
    end_year = valid_year(source.get("acs_end_year")) if kind == "acs_5year" else None
    gazetteer_year = valid_year(source.get("gazetteer_year")) if kind == "acs_5year" else None
    layout = source.get("acs_layout")
    return {
        "kind": kind,
        "acs_start_year": end_year - 4 if end_year else None,
        "acs_end_year": end_year,
        "gazetteer_year": gazetteer_year,
        "acs_layout": (
            layout
            if kind == "acs_5year" and isinstance(layout, str) and layout in {"table", "sequence"}
            else None
        ),
        "research_available": bool(research_available),
        "family_income_available": bool(research_available and family_income_available),
    }


# Census 2024 Subject Definitions, Appendix A: open-ended median intervals.
# The FTP files encode these as one below/above the published boundary.
_MEDIAN_BOUNDS_2024 = {
    "median_household_income": {2499: "2500-", 250001: "250000+"},
    "median_family_income": {2499: "2500-", 250001: "250000+"},
    "median_value": {9999: "10000-", 2000001: "2000000+"},
    "median_rent": {99: "100-", 3501: "3500+"},
}


def research_value(key: str, raw: dict, acs_end_year=None) -> int | float | str | None:
    if key == "population_density":
        population = public_number(raw.get("population"))
        land_area = public_number(raw.get("land_area"))
        if population is None or land_area is None or population < 0 or land_area <= 0:
            return None
        return round(population / land_area, 1)
    value = public_number(raw.get(key))
    if acs_end_year == 2024 and isinstance(value, int):
        boundary = _MEDIAN_BOUNDS_2024.get(key, {}).get(value)
        if boundary is not None:
            return boundary
    # Retain the source's existing top-code convention instead of exporting a
    # boundary code as if it were a precise income estimate.
    if key in {"median_household_income", "median_family_income"} and value == 250001:
        return "250000+"
    return value
