# Remote Access

GeoExplore can expose a minimal read-only web API for personal remote access.

This API wraps the existing query engine and serves the optional browser app
in [web/](../web/README.md), while remaining independently runnable.

## Install

Install the optional web dependencies:

```bash
python3 -m pip install -e ".[web]"
```

## Run locally

```bash
geoexplore-api
```

Environment variables (unchanged from earlier releases):

- `GEOCOMPARE_SQLITE_PATH`
  - path to the SQLite data product
- `GEOCOMPARE_API_HOST`
  - default: `127.0.0.1`
- `GEOCOMPARE_API_PORT`
  - default: `8000`

Example:

```bash
GEOCOMPARE_SQLITE_PATH=/path/to/default.sqlite \
GEOCOMPARE_API_HOST=0.0.0.0 \
GEOCOMPARE_API_PORT=8000 \
geoexplore-api
```

## Endpoints

- `GET /health` (repository type only; no local filesystem path)
- `GET /dataset` (recorded ACS/Gazetteer provenance and research field catalog)
- `GET /research/table?universe=places&state=CA&metrics=population,per_capita_income&sort=population&direction=desc` (complete public-source scope; 409 for legacy products and 413 for over-limit scopes)
- `GET /search?q=...&n=...`
- `GET /profile?name=...`
- `GET /similar?name=...`
- `GET /similar-form?name=...`
- `GET /resolve?query=...`
- `GET /remoteness?...`
- `GET /local-average?...`

These endpoints are read-only and return JSON. GeoExplore uses the existing
query routes with two additive response fields: `coordinates` on geography
summaries (nullable Census reference points), and `differences` on similarity
rows (shares of weighted squared distance). Existing SQLite products remain
usable; no schema change is needed.

Similarity API notes:

- `similar` and `similar-form` support:
  - `universe`
  - `universes`
  - `in_state`
  - `in_county`
  - `in_zcta`
- `universe` and `universes` are mutually exclusive
- use at most one of:
  - `in_state`
  - `in_county`
  - `in_zcta`

## Deployment notes

- A `systemd` example unit is provided at `deploy/geocompare-api.service`.
  Adapt its placeholders to the deployment account and data location. If using
  the stack helper, install it as `geocompare.service` or set
  `GEOCOMPARE_SERVICE` to match the installed unit.
- When upgrading to 0.18.0, change the installed unit's executable from
  `geocompare-api` to `geoexplore-api` (preserving its environment and working
  directory), reload the service manager, then restart after installing the new
  package. The example unit already uses the new command.
- Prefer binding the API to `127.0.0.1` and placing a reverse proxy such as
  Caddy or Nginx in front of it.
- Keep the first deployment minimal:
  - one app process
  - one SQLite file
  - no background workers
  - no writable public endpoints

## Scope

The API is appropriate for personal remote access and as a stepping stone
toward a richer web interface.

See the [web setup](../web/README.md) for browser development and deployment.
GeoResolve is an optional separate service for address and coordinate resolution.
