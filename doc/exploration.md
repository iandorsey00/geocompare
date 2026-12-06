# GeoExplore workflows

GeoExplore is the user-facing product; GeoCompare is the independently
installable Python analytical engine. The software uses deterministic queries
against public datasets, not a generative AI service.

## Explore

Search by a place name or choose a point on the interactive map. Search results
appear as reference points alongside the existing accessible result list.
Profiles retain their boundary map, metrics, comparisons, nearest geographies
and two similarity modes. A public geographic coordinate is an approximate
reference point; it is not a boundary or an individual address.

Addresses, map URLs and coordinates take you to the location resolver. Review
the query before sending it to the configured GeoResolve service. Current
location is requested only on demand. Resolved geographies can be opened in
the main Explore workflow. Location inputs are not stored in share links.

## Discover

Use ranking and remoteness to ask where a characteristic occurs. Results remain
available while navigating the workspace, and mapped rows open their profiles.
Ranking exports include just the displayed result set; see [table exports](wiki-tables.md)
for complete data exports from the CLI.

A comparison selection stays visible while navigating. Remove a selection
individually or open the comparison. The brand button starts a new investigation.

## Understand the result

Similarity retains the existing weighted Euclidean distance. A smaller distance
indicates a closer match in the selected model. When available, the explanation
shows the largest contributions to the squared distance, expressed as a share
of the total. These are model differences, not causal explanations. The
built-form mode emphasizes housing and density, rather than demographic similarity.

Distances in nearest and remoteness are straight-line reference-point
measurements, not travel times. Public estimates have sampling uncertainty;
verify the actual source year, geographic definitions, and overlay provenance
before drawing conclusions. The application does not infer individual traits
from area averages.

## Mapping direction

OpenStreetMap remains the default basemap. When tiles cannot load, the explorer
falls back to bundled public Census state outlines for orientation. Optional
proprietary imagery should
be a separate provider, not mixed or cached contrary to its license. Existing
external Google Maps and Street View links work without API keys. Google Maps
has a paid/keyed in-app JavaScript API. Google Earth on the web does not have an
embed/client API; use an external handoff or the map's **Download KML** action rather than treating
Earth Engine as a viewer. The export contains only public mapped reference points.

Evaluate open street-imagery providers (such as KartaView or Panoramax)
independently of the basemap. If a keyed provider is implemented, keep the
default key-free, use explicitly restricted browser keys or server-side secret
storage as appropriate, do not put keys in share links or exports, and disclose
billing and third-party location sharing. No credential store or Google SDK
is enabled in this version.

References: [OSM tile policy](https://operations.osmfoundation.org/policies/tiles/),
[Maps URLs](https://developers.google.com/maps/documentation/urls/quick-reference),
[Google API key guidance](https://developers.google.com/maps/api-security-best-practices),
[Google Earth quick reference](https://developers.google.com/maps/documentation/earth/quick-reference).


## Research complete geographic tables

Choose **Research** to select a geographic scope (states, counties, places,
or census tracts), source metrics, and sort order. The preview is paginated,
but CSV and draft MediaWiki exports include the entire returned scope.
Select a geography name to open its profile, then use **Back to Research**
to resume the same table, filters, sort order and page; open the link in a new
tab using standard browser shortcuts. The
backend rejects scopes over 10,000 rows rather than silently truncating them.

New SQLite builds retain official source labels and selected Census estimates
before user overlays are applied and record the ACS period and Gazetteer year.
Old datasets continue to support existing exploration tools but require a
source rebuild for Research. Coverage depends on the source files actually
loaded; verify the source period, geography coverage, and estimates before use.
See [Reproducible public-data tables](wiki-tables.md) for the Wikipedia workflow.
