# Changelog

## 0.18.0 — 2026-12-06

- Renamed all three installed commands to `geoexplore`, `geoexplore-gui`, and
  `geoexplore-api`. The former executable names are no longer installed.
- Updated help and version output, command examples, data acquisition messages,
  and the API launch template. Reinstall the Python package and update any
  scripts or service units that invoke the old executable names before use.
- Existing CLI arguments, Python imports, API routes, environment variables,
  SQLite data products, and geographic discovery functionality are unchanged.

## 0.17.0 — 2026-12-06 — GeoExplore

The first GeoExplore release consolidates the Phase 2 geographic discovery
workspace and reproducible public research workflow. The GeoCompare Python
package, CLI, GUI, API routes, and existing SQLite products remain compatible.
Research requires a database rebuilt from public Census source files; the
previous nationwide product was validated against 2020–2024 ACS and the
2024 Gazetteer. GeoResolve remains an independent optional service.

- Improved automatic Census discovery: verify complete ACS table releases, stop at the newest verified release, and prefer a single complete matching-year Gazetteer.
- Updated and pinned official CI actions to supported Node 24 versions; split the map library into a separately cached frontend chunk.
- Verified the patched Black 26.10.1 dependency, with clean Python and npm dependency audits.

- Renamed the consolidated repository to `geoexplore` while retaining `geocompare` package, CLI, and API compatibility.

- Made the Research state requirement visible and focused the State selector with an inline validation message when a scoped table cannot be built.

- Linked Research geography names directly to profiles, preserving the table, controls, pagination, scroll and keyboard focus on return.
- Bundled the open-source Inter variable font locally and refined Research table overflow and metric controls on narrow screens.
- Formatted Research previews and wiki drafts with grouped numbers and currency symbols, while retaining machine-readable CSV values and explicit median interval boundaries.

- Corrected Gazetteer ingestion for header layouts both with and without GEOIDFQ, using actual ACS geography identifiers for joins, including modern metro, urban area, and ZIP geography prefixes.
- Preserved the published 2024 ACS open-ended median intervals for income, housing value, and contract rent in public research tables.
- Indexed place latitude during ZIP-area label generation, avoiding exhaustive nationwide distance scans while retaining the existing exact-distance and nearby-population scoring.

- Rebranded the browser app as GeoExplore, retaining the GeoCompare package, CLI and API.
- Added a unified map-centered exploration workspace, location handoff, and persistent comparison context.
- Added geographic reference-point maps for search, ranking, remoteness, nearest and similarity results, with a public Census outline fallback when basemap tiles are unavailable.
- Explained weighted similarity distance contributions without changing the ranking model.
- Added deterministic ranking CSV and draft wiki exports, and KML export of public map reference points.
- Added research/source caveats, privacy guidance, and regression tests.
- Added a Research workspace with recorded dataset provenance, complete scoped CSV/wiki exports, optional ACS median family income, and source snapshots isolated from custom overlays. Existing SQLite products remain usable without migration; a source rebuild enables Research.
- Removed internal repository filesystem paths from public health responses.

## 0.16.0 — 2026-12-05

This release establishes the consolidated GeoCompare baseline. The existing
geographic discovery features, calculations, and interface are retained.

### Changed

- GeoCompare Web is now maintained in the same repository as the Python engine,
  CLI, GUI, and API, under `web/`.
- The Python package, API, and browser app share one product version; GeoResolve
  remains a separate service.
- Updated supported runtimes to Python 3.11+ and Node.js 22.13+ on the Node 22 LTS
  line (Node 24+ recommended).
- Refreshed dependencies, code style, configuration, documentation, and CI.
- Local web development forwards API requests to the local backend by default.

### Fixed

- Included the bundled neighborhood reference data in the standalone Python wheel.
- Removed machine-specific defaults and deployment-specific metadata from source.
- Added tests for API version reporting, client routes, packaging, and version
  consistency, plus a browser smoke test against synthetic data.
- Corrected the API reference to distinguish bundled endpoints from optional
  map-link support; the existing local browser fallback is unchanged.

### Upgrade notes

- Clone or update the GeoCompare repository; use `web/` to build the browser app.
- Install Python and Node versions supported by this release before deploying.
- Reinstall Python extras and run `npm ci` in `web/`.
- Existing SQLite data products remain separate; no schema migration is introduced
  in this release. Back up the deployed data product before changing software.
- Keep GeoResolve configuration separate. The discovery-focused product redesign
  is intentionally not part of this release.

See the [README](README.md) and [deployment guide](web/deploy/first-deploy.md).
