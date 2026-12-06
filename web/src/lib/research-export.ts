import type { DatasetProvenance, ResearchTable } from "./types";
import { tableCsv, tableWikitext } from "./table-export";
import { formatResearchValue, researchSortValue } from "./research-format";

export function datasetLabel(dataset: DatasetProvenance): string {
  if (dataset.kind === "synthetic") return "Illustrative test dataset";
  if (dataset.kind !== "acs_5year" || !dataset.acs_end_year || !dataset.acs_start_year) {
    return "ACS vintage not recorded";
  }
  const gazetteer = dataset.gazetteer_year ? ` · Gazetteer ${dataset.gazetteer_year}` : "";
  return `ACS ${dataset.acs_start_year}–${dataset.acs_end_year}${gazetteer}`;
}

export function researchCsv(table: ResearchTable): string {
  // Every row carries the recorded years so a CSV remains interpretable after sorting or filtering.
  const headers = [
    "Geography", "GEOID", "State",
    ...table.fields.map((field) => `${field.label} (${field.unit}) [${field.source}]`),
    "Dataset kind", "ACS period start", "ACS period end", "Gazetteer year",
  ];
  const values = table.rows.map((row) => [
    row.name, row.geoid, row.state,
    ...table.fields.map((field) => row.values[field.key]),
    table.dataset.kind, table.dataset.acs_start_year, table.dataset.acs_end_year,
    table.dataset.gazetteer_year,
  ]);
  return tableCsv(headers, values);
}

export function researchWikitext(table: ResearchTable): string {
  const headers = ["Geography", "GEOID", "State", ...table.fields.map(
    (field) => `${field.label} (${field.unit})`,
  )];
  const values = table.rows.map((row) => [
    row.name, row.geoid, row.state, ...table.fields.map((field) => ({
      display: formatResearchValue(field, row.values[field.key]),
      sortValue: researchSortValue(row.values[field.key]),
    })),
  ]);
  // Provenance comes from the exact query snapshot, never from a presumed latest release.
  const sourceComment = [
    "Draft geographic data table. Verify the scope, data and source citations before publication.",
    datasetLabel(table.dataset),
    `Scope: ${table.scope.universe}, ${table.scope.state ?? "all states"}; ${table.count} rows.`,
    ...table.fields.map((field) => `${field.label}: ${field.source}`),
  ].join(" ").replace(/--/g, "—");
  return tableWikitext(headers, values, sourceComment);
}
