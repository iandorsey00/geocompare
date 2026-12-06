# GeoExplore

**Understand and discover places.**

GeoExplore is an interactive geographic discovery workspace built on the
GeoCompare analytical engine. Search for a place, explore a map, discover
ranked or remote places, compare profiles, and investigate nearby or similar
geographies. The Python package (internally named `geocompare`),
`geoexplore` CLI, optional GUI and read-only HTTP API remain independently
usable. The canonical repository is
[geoexplore](https://github.com/iandorsey00/geoexplore).

See the [exploration guide](doc/exploration.md) for workflows and the [table export guide](doc/wiki-tables.md) for reproducible research.

## Project structure

| Path | Responsibility |
| --- | --- |
| `geocompare/` | Python data engine, CLI, optional GUI and API |
| `web/` | React and TypeScript browser app |
| `scripts/` | Public-data acquisition and build tools |
| `tests/` | Python tests |
| `doc/` | Reference documentation |
| `deploy/`, `web/deploy/` | API and web deployment templates |

The Python package does not require Node.js. GeoResolve is an optional external
service for address and coordinate resolution.

## Install and query locally

Requires Python 3.11 or later.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python scripts/fetch_latest_acs.py --out-dir /path/to/data
geoexplore build /path/to/data
geoexplore query search "San Francisco"
geoexplore query profile "San Francisco city, California"
```

![CLI remoteness query](docs/portfolio/screenshots/01-remoteness-workflow.png)

See the [setup guide](doc/setup.md) for data requirements and upgrading from earlier
versions. The installed commands are `geoexplore`, `geoexplore-gui`, and
`geoexplore-api`.

## Web development

Install Node.js 22.13+ on the Node 22 LTS line, or Node 24+ (recommended). In the activated Python
environment, start the API:

```bash
python -m pip install -e ".[web]"
geoexplore-api
```

In another terminal from the repository root:

```bash
npm --prefix web ci
npm --prefix web run dev
```

Vite forwards API requests to the local backend by default. See
[web/README.md](web/README.md) for configuration, optional GeoResolve, and
deployment. A populated SQLite data product is required for real queries.

## Quality checks

```bash
python -m pip install -e ".[dev,web,portfolio]"
npm --prefix web ci
make check
```

Python and frontend checks also run independently in CI.

## Documentation

- [Changelog](CHANGELOG.md)
- [Documentation index](doc/index.md)
- [GeoExplore workflows](doc/exploration.md)
- [Research and Wikipedia table exports](doc/wiki-tables.md)
- [Architecture](doc/architecture.md)
- [CLI commands](doc/commands.md)
- [API and remote access](doc/remote-access.md)
- [Web development and deployment](web/README.md)
- [Portfolio captures](docs/portfolio/README.md) and [web captures](web/docs/portfolio/README.md)

Keep data artifacts, private infrastructure configuration, and filled environment
files outside version control.
