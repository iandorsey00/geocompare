# Validate a public research dataset

Run validation before publishing a build from a new Census vintage. Use a
separate working directory and database; do not replace a deployed database
while checking source coverage.

For the 2020–2024 ACS five-year release and the matching 2024 Gazetteer:

```bash
python scripts/fetch_latest_acs.py --out-dir /path/to/public-sources --acs-year 2024 --gazetteer-year 2024
```

The normal `geoexplore build` command builds into the default SQLite file. To
build into a separate SQLite file without modifying the default data product, use the same build
engine with an explicitly selected repository:

```python
from pathlib import Path

from geocompare.repository.sqlite_repository import SQLiteRepository
from geocompare.services.query_service import QueryService

engine = QueryService()
engine.sqlite_path = Path("/path/to/new-validation.sqlite")
engine.sqlite_repository = SQLiteRepository(engine.sqlite_path)
engine.primary_repository = engine.sqlite_repository
assert not engine.sqlite_path.exists()
engine.create_data_products(Path("/path/to/public-sources"))
```

Audit the new product against the original downloaded files:

```bash
python scripts/validate_research_dataset.py /path/to/new-validation.sqlite /path/to/public-sources --year 2024
```

This command reads the database in read-only mode and independently parses the
Census geography, estimate, and Gazetteer files. It reports coverage, identifiers,
estimate discrepancies, land-area differences, integrity, selected scope
completeness, and query timings. An unsuccessful check exits with status 1.
The optional median family income source is checked when available.
The audit is intended for nationwide, matching-year table-based ACS products;
it does not certify vintage-mismatched or partial sources.

The report contains aggregate counts and timings, not raw geography records,
source paths, overlay data or credentials. Keep generated databases and
downloaded sources out of Git. Source verification does not substitute for
checking margins of error or article-specific inclusion criteria.

## Nationwide 2020–2024 validation

A fresh build from the Census Bureau's
[ACS Summary File](https://www2.census.gov/programs-surveys/acs/summary_file/)
and [2024 Gazetteer](https://www.census.gov/geographies/reference-files/time-series/geo/gazetteer-files.html)
completed on December 5, 2026, with no overlays.

| Research scope | Census geographies | GeoExplore geographies |
| --- | ---: | ---: |
| States and state equivalents | 52 | 52 |
| Counties and county equivalents | 3,222 | 3,222 |
| Places | 32,330 | 32,330 |
| Census tracts | 85,382 | 85,382 |
| **Total** | **120,986** | **120,986** |

All four scopes matched their source identifiers, names, states, and land
areas. Seven ACS estimate fields were compared for every research geography,
including missing estimates. There were no discrepancies. The B19301
per-capita-income source file omitted 645 geographies (589 places and 56
tracts); all remain present in GeoExplore with blank income cells. Those
omissions are reported separately from mismatches.

The complete product contained 158,331 profiles and 157,217 similarity
vectors (1,114 skipped because of inadequate data). The build took 5 minutes
29 seconds, peaked at 9.1 GiB resident memory, and produced a roughly 2.2 GiB
SQLite database. SQLite integrity checks passed.

Representative local API round-trip timings (three runs; not production
network latency):

| Scope | Records | Observed range |
| --- | ---: | ---: |
| California counties | 58 | 6–8 ms |
| California places | 1,618 | 51–55 ms |
| California tracts | 9,129 | 330–393 ms |
| Texas places | 1,863 | 60–74 ms |
| Texas tracts | 6,896 | 215–269 ms |

The browser built the California place table in approximately 206 ms and
downloaded all 1,618 rows in CSV and draft MediaWiki formats. It also returned
all 58 California counties. Existing search, profile, ranking, nearest,
similarity and CLI search checks passed against the same database.

Validation exposed and corrected the Gazetteer header-layout incompatibility,
unformatted 2024 open-ended median intervals, and exhaustive ZIP-area
reference-place scans. In a sample of 100 real ZIP-area queries against 32,330
places, the indexed implementation matched all original reference selections
and reduced runtime from 2.161 seconds to 0.078 seconds (including index setup).
These results describe the isolated test environment; actual build and query
performance depends on hardware and workload.
