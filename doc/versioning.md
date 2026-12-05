# Versioning Policy

GeoCompare uses Semantic Versioning (`MAJOR.MINOR.PATCH`):

- `MAJOR`: incompatible public CLI/API behavior (before 1.0, a minor bump may
  also communicate a compatibility change).
- `MINOR`: meaningful functionality, UX improvements, or structural milestones.
- `PATCH`: bug fixes, dependency updates, and internal maintenance.

## One product version

The engine, CLI, API, and web interface share one GeoCompare release version.
`geocompare/__init__.py` defines the authoritative version, which Python
packaging and the API read directly. The web package and lockfile mirror it;
a test checks that all three declarations agree.

GeoResolve remains independently versioned. Census data vintage and SQLite
schema version are distinct from the software release version; a new software
release does not necessarily require rebuilding the database.

## Release checklist

1. Update the authoritative version and both web package declarations.
2. Review [CHANGELOG.md](../CHANGELOG.md) and the documentation.
3. Run `make check`, the browser smoke test, dependency audits, and package
   verification; check the built frontend and API report the release version.
4. Commit the release, tag it `vMAJOR.MINOR.PATCH`, and publish release notes.
5. Deploy separately when requested. See the
   [deployment and rollback instructions](../web/deploy/first-deploy.md).
