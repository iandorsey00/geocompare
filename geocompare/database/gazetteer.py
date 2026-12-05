"""Normalize Census Gazetteer layouts by column name instead of position."""

from collections import defaultdict

GAZETTEER_COLUMNS = (
    "USPS",
    "GEOID",
    "GEOIDFQ",
    "ANSICODE",
    "NAME",
    "LSAD",
    "FUNCSTAT",
    "ALAND",
    "AWATER",
    "ALAND_SQMI",
    "AWATER_SQMI",
    "INTPTLAT",
    "INTPTLONG",
)
_REQUIRED_COLUMNS = {
    "GEOID",
    "ALAND",
    "AWATER",
    "ALAND_SQMI",
    "AWATER_SQMI",
    "INTPTLAT",
    "INTPTLONG",
}


def index_acs_geoids(geographies):
    """Index actual ACS geography keys, including year-specific nonstandard prefixes."""
    index = defaultdict(set)
    for sumlevel, geoid in geographies:
        if "US" in geoid:
            index[(sumlevel, geoid.split("US", 1)[1])].add(geoid)
    return index


def match_geoid(sumlevel, geoid, fully_qualified, acs_index):
    """Match Gazetteer IDs to ACS without treating state components as whole states."""
    suffix = geoid.split("US", 1)[-1]
    conventional = f"{sumlevel}0000US{suffix}"
    candidates = acs_index.get((sumlevel, suffix), set())
    if conventional in candidates:
        return conventional
    legacy_conventional = f"{sumlevel}00US{suffix}"
    if legacy_conventional in candidates:
        return legacy_conventional
    if sumlevel == "040":
        # A state-level geographic component is not the whole state.
        return conventional
    if fully_qualified in candidates:
        return fully_qualified
    if len(candidates) == 1:
        return next(iter(candidates))
    # Preserve an explicitly supplied qualified ID or the historical conventional
    # ID if a geography has no corresponding ACS row. The join will exclude it.
    return fully_qualified or (geoid if "US" in geoid else conventional)


def normalize_gazetteer_rows(rows, sumlevel, acs_index=None):
    """Return canonical rows, supporting both legacy and GEOIDFQ-era headers."""
    if not rows:
        raise ValueError("Empty Census Gazetteer file")
    header = [column.strip().lstrip("\ufeff").upper() for column in rows[0]]
    if not _REQUIRED_COLUMNS.issubset(header):
        raise ValueError(
            f"Missing required Gazetteer columns: {sorted(_REQUIRED_COLUMNS - set(header))}"
        )
    acs_index = acs_index or {}
    normalized = []
    for row in rows[1:]:
        if not row or not any(row):
            continue
        values = dict(zip(header, (value.strip() for value in row)))
        geoid = values.get("GEOID", "")
        if not geoid:
            continue
        qualified = match_geoid(sumlevel, geoid, values.get("GEOIDFQ", ""), acs_index)
        values["GEOID"] = qualified
        values["GEOIDFQ"] = qualified
        values.setdefault("USPS", "US")
        if sumlevel == "860":
            values.setdefault("NAME", f"ZCTA5 {geoid.split('US', 1)[-1]}")
        normalized.append([values.get(column, "") for column in GAZETTEER_COLUMNS])
    return normalized
