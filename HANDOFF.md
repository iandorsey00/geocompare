# GeoExplore handoff

GeoExplore is a single product with the GeoCompare Python engine, CLI, API, and
React/TypeScript browser app in `web/`. GeoResolve remains an external service.

## Baseline

The web source was imported from its former standalone repository at
`f8dfa7b`. The original repository is retained separately; its earlier
history contained deployment details that should not be copied into this
repository. Existing GeoCompare history is unchanged.

Release 0.16.0 establishes this baseline and synchronizes the component versions.
See [CHANGELOG.md](CHANGELOG.md) for the release scope.

This baseline intentionally preserves existing query and interface behavior.
Phase 2 introduces the GeoExplore workspace while preserving the analytical engine. See [exploration](doc/exploration.md) for the product direction and scope.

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
