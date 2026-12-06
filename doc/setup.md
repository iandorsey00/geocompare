# Setup

If setup fails at any step, capture the command and full error text.

## Supported platforms

- macOS is the primary supported platform.
- Linux and WSL should work with minor or no changes.
- Windows may work, but current development/testing is focused on Unix-like shells.

## Prerequisites

- Python `3.11+`
- `unzip`
- Enough free disk space for ACS and gazetteer inputs

## Install GeoExplore

```bash
git clone https://github.com/iandorsey00/geoexplore.git
cd geoexplore
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

## Upgrade from GeoExplore 0.17 or earlier

In your existing activated virtual environment, reinstall the package:

```bash
python -m pip install -e .
```

Use `geoexplore`, `geoexplore-gui`, and `geoexplore-api` from 0.18.0 onward.
The previous executable names are no longer installed. Query arguments,
existing SQLite files, Python imports, and environment variables are unchanged.
If you run the API as a service, update its launch command before restarting it
(see [remote access](remote-access.md)).

## Prepare source data

The recommended workflow is to fetch the latest compatible ACS and gazetteer
files automatically. Discovery checks available releases newest-first and, for
modern ACS releases, verifies all required estimate tables before choosing a
year. It prefers a complete matching-year Gazetteer; a different vintage is
reported explicitly. Gazetteer files are not mixed across years.

```bash
python3 scripts/fetch_latest_acs.py --out-dir /path/to/data
```

Useful variants:

```bash
python3 scripts/fetch_latest_acs.py --out-dir /path/to/data --archive-existing
python3 scripts/fetch_latest_acs.py --out-dir /path/to/data --clean
```

Manual download still works. Put ACS files, geography files, the ACS table
lookup file, and gazetteer extracts in one directory.

## Optional overlays

Supported overlay files live under:

```text
<data_dir>/overlays/
```

Canonical filenames:

- `crime_data.csv`
- `voter_data.csv`
- `project_data.csv`

You can build canonical crime and voter overlays from raw sources:

```bash
python3 scripts/fetch_overlays.py \
  --out-dir /path/to/data \
  --crime-source /path/or/url/to/crime.csv \
  --voter-source /path/or/url/to/voter.csv
```

`scripts/fetch_overlays.py` merges onto existing canonical overlay files, which
is useful for incremental state-by-state voter imports.

For overlay naming and manifest guidance, see [Overlays](./overlays.md).

## Build data products

```bash
geoexplore build /path/to/data
```

GeoCompare auto-detects the latest ACS year and latest compatible gazetteer
year present in the input directory. New SQLite builds record both years and
capture a public-source research snapshot before overlays. The optional modern
ACS table B19113 enables median family income in Research. Existing databases
remain usable; build a new product for the Research workflow.

## Verify installation

```bash
geoexplore query search "San Francisco" -n 5
geoexplore query profile "San Francisco city, California"
```

## Troubleshooting

- `command not found: geoexplore`
  - Re-run `python3 -m pip install -e .` from the repo root.
- Build fails with missing files
  - Confirm ACS files, geography files, lookup file, and gazetteer extracts are present.
- `Sorry, no geographies match your criteria.`
  - Broaden `--scope` or `--where` filters and verify the data identifier name.
- Exact geography name not found
  - Use `geoexplore query search "<name>"` first, then copy the exact display label.
