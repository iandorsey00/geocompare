# Reproducible public-data tables

GeoExplore can export a displayed ranking as CSV or a draft MediaWiki sortable
table. Exports use the current rows and values deterministically, without AI
generation or automated Wikipedia editing.

## Prepare a complete table

1. Identify the article's intended geography type, data period, columns,
   ranking metric and units. Use one ACS five-year vintage and the corresponding
   geography definitions for all rows. Do not mix different releases.
2. Build a GeoCompare database from the intended public dataset.
3. For an all-row income export, from the repository root with the Python
   environment active, run:

   ```bash
   geocompare export rows "population population_density per_capita_income median_household_income" --universe counties --in-state ca > california-counties.csv
   geocompare export rows "population population_density per_capita_income median_household_income" --universe places --in-state ca > california-places.csv
   ```

   Open the files in a spreadsheet. Sort by the article's specified income metric.
   The CLI export includes all matching rows by default; the browser ranking
   download is limited to the displayed rows.
4. If the article also needs median family income, obtain that published
   estimate directly from the matching ACS table B19113; it is not included
   in the current core income profile. Do not substitute median household income.
   Preserve missing/suppressed values and verify margins of error and dollar year.
5. Spot-check values and coverage against [Census ACS five-year data](https://www.census.gov/data/developers/data-sets/acs-5year.html).
   Cite the original Census tables and dataset vintage, not GeoExplore as a
   primary source. Update obsolete references and avoid unsupported narrative
   interpretations.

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
