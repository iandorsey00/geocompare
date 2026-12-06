# GeoExplore handoff

GeoExplore is a single product with the GeoCompare Python engine, CLI, API, and
React/TypeScript browser app in `web/`. GeoResolve remains an external service.
The [geoexplore](https://github.com/iandorsey00/geoexplore) repository is the
canonical source. The installed commands are `geoexplore`, `geoexplore-gui`,
and `geoexplore-api` from version 0.18.0. Internal Python imports and
configuration keys retain the `geocompare` naming.

## Baseline

The web source was imported from its former standalone repository at
`f8dfa7b`. The original repository is retained separately; its earlier
history contained deployment details that should not be copied into this
repository. Existing GeoCompare history is unchanged.

Release 0.16.0 establishes this baseline and synchronizes the component versions.
See [CHANGELOG.md](CHANGELOG.md) for the release scope.

This baseline intentionally preserves existing query and interface behavior.
Phase 2 introduces the GeoExplore workspace while preserving the analytical engine. See [exploration](doc/exploration.md) for the product direction and scope.

## Phase 2 milestones

- The map-centered discovery workspace, comparison context, location handoff,
  and distance explanations are implemented.
- The Research workspace exposes complete scoped public-source tables and ACS
  provenance, with deterministic CSV and draft wiki downloads. Existing SQLite
  products and CLI query syntax remain compatible (use the new command name).
  A new database build from public Census sources is required to enable Research
  with a verified vintage.
- Nationwide matching-year 2020–2024 ACS and 2024 Gazetteer validation is complete. See [research validation](doc/research-validation.md) for the repeatable audit command, coverage, performance, and missing-source limitations. Keep generated data out of Git.
- Phase 2 release readiness checks cover the validated nationwide dataset, dependency audits, package and browser checks, and automatic source discovery. Deployment is separate.

## Development

- Use [README](README.md) for setup and `make check` for validation.
- Keep the engine and API independent of Node.js.
- Keep API and web changes together when the contract changes.
- See [architecture](doc/architecture.md) and [versioning](doc/versioning.md).
- See the [shared guidelines](https://github.com/iandorsey00/guidelines) for
  engineering, accessibility, CLI, and release practices.

Prefer descriptive names, straightforward control flow, and comments explaining
intent, invariants, and non-obvious decisions. Keep configuration, credentials,
private deployment details, and raw data out of source control.
