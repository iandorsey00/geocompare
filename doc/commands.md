# Commands

GeoExplore stores runtime data products in SQLite at `bin/default.sqlite`.

## Command structure

```bash
geoexplore [--log-level LEVEL] [--version] <command> [subcommand] [options]
```

Top-level commands:

- `build`
- `sources`
- `query`
- `resolve`
- `export`

## Build

```bash
geoexplore build /path/to/data
```

Notes:

- `build` auto-detects the latest ACS and gazetteer years in the data directory.
- Overlay files, when present, are attached during build.
- Overlay metric names become queryable data identifiers.

## Sources

```bash
geoexplore sources
geoexplore sources --format json
```

Notes:

- `sources` shows built-in source information for ACS, Census geography metadata, and the canonical base overlays.
- Personal or custom overlay metrics are intentionally excluded.

## Query

### Search

```bash
geoexplore query search "San Jose" -n 10
geoexplore query search "san" --format json
```

### Profile

```bash
geoexplore query profile "San Francisco city, California"
geoexplore query profile "San Francisco city, California" --profile-view compact
geoexplore query profile-compare "Mission Viejo city, California" "Carlsbad city, California"
geoexplore query map-links "San Francisco city, California"
geoexplore query map-links "San Francisco city, California" --street-bias arterials
```

`query map-links` prints:

- an Open in Google Maps URL
- a Random Google Street View URL

Street View targeting now prefers OSM road segment centers inside the geography
boundary when boundary data is available. If that lookup fails, it falls back
to a random boundary point, and then to the centroid. This improves the odds of
Street View success but does not guarantee imagery.

`--street-bias` can be used to prefer:

- `arterials`
  - OSM `primary` and `secondary` roads
- `local-streets`
  - OSM `tertiary` and lower road classes

### Similar

```bash
geoexplore query similar "Cupertino city, California" --universe places --in-state ny -n 15
geoexplore query similar-form "Sunnyvale city, California" --universe counties --in-state nj
geoexplore query similar "Mission Viejo city, California" --universes places,tracts -n 15
```

`query similar` uses the standard demographic GeoVector.

`query similar-form` uses a built-form GeoVector that emphasizes housing and
neighborhood form signals such as density, housing density, owner occupancy,
median year built, median rooms, and average household size.

### Top / Bottom

```bash
geoexplore query top per_capita_income --where "population>=50000" --universe places
geoexplore query bottom median_year_structure_built --universe places --in-state ny
geoexplore query top population --universes places,tracts -n 20
```

### Nearest

```bash
geoexplore query nearest "ZCTA5 94104" --universe places -n 15
geoexplore query nearest "ZCTA5 94104" --universes All -n 15
```

### Remoteness

```bash
geoexplore query remoteness median_household_income 75000 --universe tracts --where "population>=2500"
geoexplore query remoteness per_capita_income 35000 --target above --scope "tracts+ca" -n 20
geoexplore query remoteness median_household_income 100000 --universe tracts --where "population_density>=2500" --county-population-min 1000000 --one-per-county
geoexplore query remoteness per_capita_income 40000 --universe places --where "population>=10000" --match-where "population>=1000"
geoexplore query remoteness per_capita_income 40000 --universes places,tracts --where "population>=10000"
```

### Local average

```bash
geoexplore query local-average median_household_income --universe tracts --neighbors 20 -n 20
geoexplore query local-average per_capita_income --scope "tracts+ca" --where "population_density>=2500" --county-population-min 1000000 --one-per-county
geoexplore query local-average median_household_income --universes "Places,Census Tracts" --neighbors 20 -n 20
```

### Distance

```bash
geoexplore query distance "Los Angeles city, California" "San Francisco city, California"
```

## Resolve

Use `resolve` when input is ambiguous and you want canonical results.

```bash
geoexplore resolve "San Francisco, CA" --state ca -n 5
geoexplore resolve "Springfield" --sumlevel 160 --format json
```

## Export

### Multiple rows

```bash
geoexplore export rows "population :income :housing" --universe places --where "population>=100000"
geoexplore export rows "population :race" --universe cbsas
geoexplore export rows "population :income" --universes places,tracts --where "population>=50000"
```

### Single profile

```bash
geoexplore export profile "New York city, New York"
geoexplore export profile "New York city, New York" --profile-view compact
```

## Output formats

Where supported:

- `--format table`
- `--format json`
- `--format csv`
- `--wide`

## Help

```bash
geoexplore --help
geoexplore query --help
geoexplore query similar --help
```
