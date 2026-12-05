# Versioning Policy

GeoCompare uses Semantic Versioning (`MAJOR.MINOR.PATCH`).

- `MAJOR`: breaking CLI/API behavior changes
- `MINOR`: backward-compatible features and UX improvements
- `PATCH`: bug fixes and internal maintenance

Current version is defined in `geocompare/__init__.py` as `__version__`.
Packaging metadata reads this value via `pyproject.toml` so version stays single-source.

The API reports the package version through its OpenAPI document. The web app
has its own package version in `web/package.json` and lockfile; both components
can be built, tested, and deployed independently from the same repository.
A structural baseline without a product release does not require a version bump.
