# Reproducible public-data tables

GeoExplore can export a displayed ranking as CSV or a draft MediaWiki sortable
table. Exports use the current rows and values deterministically, without AI
generation or automated Wikipedia editing.

## Prepare a complete table

1. Identify the article's intended geography type, data period, columns,
   ranking metric and units. Use one ACS five-year vintage and the corresponding
   geography definitions for all rows. Do not mix different releases.
2. Build a GeoCompare SQLite database from the intended public dataset. New
   builds record the actual ACS period and Gazetteer year and retain an isolated
   public-source snapshot before overlays. Existing databases require a rebuild
   for Research; existing CLI, profile and ranking queries still work.
3. In GeoExplore, choose **Research**, select **Places** or **Counties**, choose
   California, select the desired columns and sort order, and build the table.
   The full CSV and draft wiki download include all matching records in the
   dataset, not only the current preview page. Scopes over 10,000 rows are
   rejected rather than truncated. Check geographic coverage against the Census,
   since a locally built dataset may include only selected states or geographies.
4. Median family income is included when the modern ACS table B19113 is
   present at build time; the fetch script attempts to retrieve it. Missing or
   legacy estimates remain blank. Do not substitute median household income.
   If necessary, obtain the missing estimate from matching ACS table B19113.
   Preserve missing/suppressed values and verify margins of error and dollar year.
   A trailing plus or minus denotes an open-ended median interval rather than
   a precise estimate (see the Census [2024 Subject Definitions, Appendix A](https://www2.census.gov/programs-surveys/acs/tech_docs/subject_definitions/2024_ACSSubjectDefinitions.pdf)).
5. Spot-check values and coverage against [Census ACS five-year data](https://www.census.gov/data/developers/data-sets/acs-5year.html).
   Cite the original Census tables and dataset vintage, not GeoExplore as a
   primary source. Update obsolete references and avoid unsupported narrative
   interpretations.

The existing CLI all-row export is also available for large or legacy scopes:

```bash
geoexplore export rows "population population_density per_capita_income median_household_income" --universe places --in-state ca > california-places.csv
```

Unlike Research, normal profile-based CLI and ranking exports can include
custom overlay modifications. Verify their sources separately. Never publish
synthetic test estimates or data whose vintage is not established.

For a nationwide matching-year dataset, see [the validation procedure](research-validation.md).

Research previews and draft wiki tables use grouped numbers and currency
symbols for readability. CSV values remain unformatted numbers, with units
and source years in the headers and metadata. Missing estimates remain blank,
and open-ended intervals retain their original suffixes.

## Edit Wikipedia responsibly

Use the CSV or wiki markup as a local draft. Review the entire table, adapt
its existing columns and citations, preview the article in the source editor,
and submit the edit yourself. For a large structural change, coordinate with
the article's talk page first.

English Wikipedia restricts generative LLM-written article content. Using
software developed with AI assistance is distinct from using an LLM to create
article content; a deterministic data formatter still needs source verification
and human judgment. Do not use an LLM to invent data, rewrite article prose,
or generate citations. Follow the project's assisted/bot editing policy before
any automated or repeated on-wiki editing. GeoExplore never logs in or posts edits.

See [Wikipedia's writing guideline](https://en.wikipedia.org/wiki/Wikipedia:Writing_articles_with_large_language_models),
[verifiability policy](https://en.wikipedia.org/wiki/Wikipedia:Verifiability),
[bot policy](https://en.wikipedia.org/wiki/Wikipedia:Bot_policy), and
[Wikimedia Terms of Use](https://foundation.wikimedia.org/wiki/Policy:Terms_of_Use).
