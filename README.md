# GeoCompare

GeoCompare builds and queries standardized demographic and geographic data
products from public datasets. Explore places using the CLI, a read-only HTTP
API, or the browser app.

![GeoCompare web profile showing a city boundary map](web/docs/portfolio/screenshots/01-profile-overview.png)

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
geocompare build /path/to/data
geocompare query search "San Francisco"
geocompare query profile "San Francisco city, California"
```

![CLI remoteness query](docs/portfolio/screenshots/01-remoteness-workflow.png)

See the [setup guide](doc/setup.md) for data requirements.

## Web development

Install Node.js 22.13+ on the Node 22 LTS line, or Node 24+ (recommended). In the activated Python
environment, start the API:

```bash
python -m pip install -e ".[web]"
geocompare-api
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
- [Architecture](doc/architecture.md)
- [CLI commands](doc/commands.md)
- [API and remote access](doc/remote-access.md)
- [Web development and deployment](web/README.md)
- [Portfolio captures](docs/portfolio/README.md) and [web captures](web/docs/portfolio/README.md)

Keep data artifacts, private infrastructure configuration, and filled environment
files outside version control.
