import type { RankingRow } from "./types";

type Cell = string | number | null | undefined;

function csvCell(value: Cell): string {
  // Protect spreadsheets against formulas introduced by text cells.
  let text = String(value ?? "");
  if (typeof value === "string" && /^[\s]*[=+@-]/.test(text) && !/^-?\d[\d,.]*$/.test(text)) text = "'" + text;
  return '"' + text.replace(/"/g, '""') + '"';
}

function wikiCell(value: Cell): string {
  // Treat public geography names as literal values, not MediaWiki syntax.
  return String(value ?? "—").replace(/\&/g, "&amp;")
    .replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/\|/g, "&#124;").replace(/\{/g, "&#123;").replace(/\}/g, "&#125;")
    .replace(/\[/g, "&#91;").replace(/\]/g, "&#93;").replace(/[\r\n]+/g, " ");
}

export function rankingTable(rows: RankingRow[], metricLabel: string) {
  const headers = ["Rank", "Geography", "GEOID", "Population", metricLabel];
  const values: Cell[][] = rows.map((row, index) => [
    index + 1, row.geography.name, row.geography.geoid, row.geography.population, row.metric_value,
  ]);
  return { headers, values };
}

export function rankingCsv(rows: RankingRow[], metricLabel: string): string {
  const { headers, values } = rankingTable(rows, metricLabel);
  return [headers, ...values].map((row) => row.map(csvCell).join(",")).join("\r\n") + "\r\n";
}

export function rankingWikitext(rows: RankingRow[], metricLabel: string): string {
  const { headers, values } = rankingTable(rows, metricLabel);
  return [
    "<!-- Draft data table: verify geography scope, ACS dataset vintage, units and citations before publishing. -->",
    '{| class="wikitable sortable"',
    "! " + headers.map(wikiCell).join(" !! "),
    ...values.flatMap((row) => ["|-", "| " + row.map(wikiCell).join(" || ")]),
    "|}",
  ].join("\n");
}

export function downloadFile(filename: string, contents: string, type: string) {
  const url = URL.createObjectURL(new Blob([contents], { type }));
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  // Keep the URL alive until the browser has started processing the download.
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}
