"""Complete, reproducible research tables from the isolated public snapshot."""

from dataclasses import asdict

from geocompare.models.research import (
    FIELD_BY_KEY,
    MAX_RESEARCH_ROWS,
    RESEARCH_FIELDS,
    RESEARCH_UNIVERSES,
    public_dataset_metadata,
    research_value,
)
from geocompare.tools.state_lookup import StateLookup


class ResearchUnavailableError(ValueError):
    pass


class ResearchLimitError(ValueError):
    pass


def dataset_catalog(repository):
    metadata = (
        repository.get_public_dataset()
        if hasattr(repository, "get_public_dataset")
        else public_dataset_metadata()
    )
    return {
        "dataset": metadata,
        "research_fields": [asdict(field) for field in RESEARCH_FIELDS],
        "universes": list(RESEARCH_UNIVERSES),
        "max_rows": MAX_RESEARCH_ROWS,
    }


def research_table(repository, universe, state, metrics, sort="name", direction="asc"):
    if universe not in RESEARCH_UNIVERSES:
        raise ValueError("Choose states, counties, places, or tracts.")
    state = (state or "").strip().lower()
    if state and state not in StateLookup().get_abbrevs(lowercase=True):
        raise ValueError("Choose a valid two-letter state abbreviation.")
    if universe != "states" and not state:
        raise ValueError("Choose a state for county, place, or tract research.")
    metric_keys = [value.strip() for value in metrics.split(",") if value.strip()]
    if not metric_keys or len(metric_keys) != len(set(metric_keys)):
        raise ValueError("Choose at least one metric, without duplicates.")
    if any(key not in FIELD_BY_KEY for key in metric_keys):
        raise ValueError("Only listed public Census research metrics can be exported.")
    if sort not in {"name", *metric_keys} or direction not in {"asc", "desc"}:
        raise ValueError("Choose a selected metric or geography name and a valid sort direction.")

    if not hasattr(repository, "query_public_research"):
        raise ResearchUnavailableError("This dataset has no isolated public research snapshot.")
    dataset, raw_rows = repository.query_public_research(
        RESEARCH_UNIVERSES[universe], state, MAX_RESEARCH_ROWS
    )
    if not dataset["research_available"]:
        raise ResearchUnavailableError(
            "This dataset predates public research snapshots. Rebuild from the source files "
            "to enable research tables. Existing profile and ranking queries still work."
        )
    if len(raw_rows) > MAX_RESEARCH_ROWS:
        raise ResearchLimitError(
            f"This scope exceeds {MAX_RESEARCH_ROWS:,} rows. Use a smaller scope "
            "or the existing CLI export for very large datasets; no partial table was returned."
        )
    geoids = [row["geoid"] for row in raw_rows]
    if any(not geoid for geoid in geoids) or len(set(geoids)) != len(geoids):
        raise ResearchUnavailableError(
            "The selected source scope contains missing or duplicate geography identifiers. "
            "Review the source data before exporting a complete table."
        )

    rows = [
        {
            "name": raw["name"],
            "geoid": raw["geoid"],
            "state": raw["state"].upper(),
            "values": {
                key: research_value(key, raw, dataset["acs_end_year"]) for key in metric_keys
            },
        }
        for raw in raw_rows
    ]
    # Preserve deterministic GEOID tie-breaking and keep missing values last
    # for both ascending and descending sorts.
    rows.sort(key=lambda row: row["geoid"])
    if sort == "name":
        rows.sort(key=lambda row: row["name"].casefold(), reverse=direction == "desc")
    else:
        populated = [row for row in rows if row["values"][sort] is not None]
        missing = [row for row in rows if row["values"][sort] is None]

        def sort_value(row):
            value = row["values"][sort]
            if isinstance(value, str):
                boundary = float(value[:-1])
                return boundary + (1 if value.endswith("+") else -1)
            return value

        populated.sort(key=sort_value, reverse=direction == "desc")
        rows = populated + missing

    return {
        "dataset": dataset,
        "scope": {"universe": universe, "state": state.upper() or None},
        "sort": {"field": sort, "direction": direction},
        "fields": [asdict(FIELD_BY_KEY[key]) for key in metric_keys],
        "count": len(rows),
        "complete": True,
        "rows": rows,
    }
