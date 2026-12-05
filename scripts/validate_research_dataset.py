#!/usr/bin/env python3
"""Read-only audit of a table-based ACS research database against its public source files.

Requires matching-year ACS and Gazetteer input files from fetch_latest_acs.py.
No database writes, external API requests, or raw records in the report.
"""

import argparse
import csv
import json
import sqlite3
from pathlib import Path
from time import perf_counter

from geocompare.repository.sqlite_repository import SQLiteRepository
from geocompare.services.research_service import research_table

# Independent source mappings; don't import production metric extraction logic.
GEOGRAPHY_FILES = {"040": "state", "050": "counties", "140": "tracts", "160": "place"}
ACS_TABLES = {
    "population": "B01003",
    "median_age": "B01002",
    "per_capita_income": "B19301",
    "median_household_income": "B19013",
    "median_family_income": "B19113",
    "median_value": "B25077",
    "median_rent": "B25058",
}
MISSING_ESTIMATES = {-666666666, -222222222, -333333333, -555555555, -888888888, -999999999}


def number(raw):
    if not raw:
        return None
    value = float(raw)
    return None if value in MISSING_ESTIMATES else value


def read_csv(path, delimiter=None):
    with path.open(newline="", encoding="utf-8-sig") as source:
        if delimiter is None:
            delimiter = "|" if "|" in source.readline() else "\t"
            source.seek(0)
        reader = csv.DictReader(source, delimiter=delimiter)
        if reader.fieldnames:
            reader.fieldnames = [field.strip() for field in reader.fieldnames]
        yield from reader


def audit(database, sources, year):
    if not database.is_file():
        raise FileNotFoundError(database)
    repository = SQLiteRepository(database)
    dataset = repository.get_public_dataset()
    if (
        not dataset["research_available"]
        or dataset["acs_layout"] != "table"
        or dataset["acs_end_year"] != year
        or dataset["gazetteer_year"] != year
    ):
        raise ValueError(
            "The database must contain matching-year table-based public research data."
        )

    conn = sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        integrity = conn.execute("PRAGMA quick_check").fetchone()[0]
        profile_counts = dict(
            conn.execute("SELECT sumlevel, count(*) FROM public_research_rows GROUP BY sumlevel")
        )
        stored = [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM public_research_rows WHERE sumlevel IN ('040','050','140','160')"
            )
        ]
    finally:
        conn.close()
    rows = {row["geoid"]: row for row in stored}
    duplicate_count = len(stored) - len(rows)

    geography = {
        row["GEO_ID"]: row
        for row in read_csv(sources / f"Geos{year}5YR.txt", "|")
        if row["SUMLEVEL"] in GEOGRAPHY_FILES and row["COMPONENT"] == "00"
    }
    coverage = {}
    for level, filename in GEOGRAPHY_FILES.items():
        expected = {key for key, row in geography.items() if row["SUMLEVEL"] == level}
        found = {key for key, row in rows.items() if row["sumlevel"] == level}
        areas = {
            f"{level}0000US{row['GEOID'].strip()}": number(row["ALAND_SQMI"].strip())
            for row in read_csv(sources / f"{year}_Gaz_{filename}_national.txt")
        }
        comparable = found & areas.keys()
        coverage[level] = {
            "census_geographies": len(expected),
            "database_geographies": len(found),
            "missing": len(expected - found),
            "extra": len(found - expected),
            "land_area_comparisons": len(comparable),
            "missing_gazetteer": len(found - areas.keys()),
            "land_area_mismatches": sum(rows[key]["land_area"] != areas[key] for key in comparable),
        }

    identity_mismatches = sum(
        rows[key]["name"] != geography[key]["NAME"].strip()
        or rows[key]["state"].upper() != geography[key]["STUSAB"]
        for key in rows.keys() & geography.keys()
    )
    accuracy = {}
    for metric, table in ACS_TABLES.items():
        path = sources / f"acsdt5y{year}-{table.lower()}.dat"
        if metric == "median_family_income" and not dataset["family_income_available"]:
            accuracy[metric] = {"available": False, "source_present": path.is_file()}
            continue
        estimates = {
            row["GEO_ID"]: number(row[f"{table}_E001"])
            for row in read_csv(path, "|")
            if row["GEO_ID"] in rows
        }
        accuracy[metric] = {
            "available": True,
            "comparisons": len(rows),
            "source_rows": len(estimates),
            "missing_source_rows": len(rows) - len(estimates),
            # A geography omitted by the published table must remain blank,
            # just like a published missing-estimate sentinel.
            "mismatches": sum(rows[key][metric] != estimates.get(key) for key in rows),
        }

    # Query the real service, including the largest California tract scope,
    # and ensure the service returns every underlying record rather than a page.
    scopes = [
        ("states", ""),
        ("counties", "CA"),
        ("places", "CA"),
        ("tracts", "CA"),
        ("places", "TX"),
        ("tracts", "TX"),
    ]
    levels = {"states": "040", "counties": "050", "places": "160", "tracts": "140"}
    metrics = ",".join([*ACS_TABLES, "land_area", "population_density"])
    timings = {}
    for universe, state in scopes:
        expected = {
            key
            for key, row in rows.items()
            if row["sumlevel"] == levels[universe] and (not state or row["state"].upper() == state)
        }
        samples = []
        for _ in range(3):
            started = perf_counter()
            result = research_table(repository, universe, state, metrics, "population", "desc")
            samples.append(round((perf_counter() - started) * 1000, 1))
        actual = {row["geoid"] for row in result["rows"]}
        density_mismatches = 0
        for row in result["rows"]:
            raw = rows[row["geoid"]]
            population, area = raw["population"], raw["land_area"]
            expected_density = (
                round(population / area, 1)
                if population is not None and area is not None and population >= 0 and area > 0
                else None
            )
            density_mismatches += row["values"]["population_density"] != expected_density
        timings[f"{universe}/{state or 'all'}"] = {
            "rows": result["count"],
            "complete": result["complete"]
            and actual == expected
            and len(actual) == result["count"],
            "density_mismatches": density_mismatches,
            "query_ms": samples,
        }

    passed = (
        integrity == "ok"
        and duplicate_count == 0
        and identity_mismatches == 0
        and coverage["040"]["census_geographies"] == 52
        and all(result["census_geographies"] > 0 for result in coverage.values())
        and all(
            all(
                result[key] == 0
                for key in ("missing", "extra", "missing_gazetteer", "land_area_mismatches")
            )
            for result in coverage.values()
        )
        and all(
            (not result["available"] and not result["source_present"])
            or (result["available"] and result["source_rows"] > 0 and result["mismatches"] == 0)
            for result in accuracy.values()
        )
        and all(
            result["complete"] and result["density_mismatches"] == 0 for result in timings.values()
        )
    )
    return {
        "passed": passed,
        "integrity": integrity,
        "dataset": dataset,
        "database_bytes": database.stat().st_size,
        "profile_counts": profile_counts,
        "duplicate_research_geoids": duplicate_count,
        "coverage": coverage,
        "identity_mismatches": identity_mismatches,
        "accuracy": accuracy,
        "scope_queries": timings,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("sources", type=Path)
    parser.add_argument("--year", type=int, required=True)
    args = parser.parse_args()
    report = audit(args.database, args.sources, args.year)
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
