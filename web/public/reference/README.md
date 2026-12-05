# Public state outline fallback

`us-states.geojson` contains the 52 coarse state/territory geometries returned
by the U.S. Census Bureau TIGERweb Generalized ACS 2022 States 20M layer.
Coordinates are rounded to three decimal places to reduce download size.
They are for orientation only, not statistical boundary calculations.

Source: https://tigerweb.geo.census.gov/arcgis/rest/services/Generalized_ACS2022/State_County/MapServer/9/query?where=1%3D1&outFields=NAME%2CGEOID&returnGeometry=true&outSR=4326&f=geojson

The app loads this public reference data only if the external basemap is
unavailable. It contains no private or user-supplied data.
