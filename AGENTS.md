# GeoExplore repository guidance

Follow the shared [project guidelines](https://github.com/iandorsey00/guidelines).
Read their Codex handoff and relevant engineering guidance when starting work.

- Keep the GeoCompare Python engine, CLI and API independently installable from the GeoExplore web app.
- Preserve existing user-facing capabilities; consult the user before removing a redundant or unnecessary feature.
- Use descriptive names, clear control flow, and concise comments for intent,
  assumptions, invariants, and non-obvious edge cases.
- Preserve existing public contracts unless a change is explicitly requested.
- Do not commit credentials, personal information, filled environment files,
  machine-specific paths, private deployment details, or generated data products.
- Run relevant checks from the repository root; `make check` runs both suites.
- Update documentation and tests alongside meaningful behavior changes.
- Do not deploy or publish a release unless requested.
