import type { RankingRow } from "./types";

type Cell = string | number | null | undefined;
type WikiCell = Cell | { display: Cell; sortValue?: number };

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

/** Format a known table shape; this is not an arbitrary CSV conversion application. */
export function tableCsv(headers: string[], values: Cell[][]): string {
  return [headers, ...values].map((row) => row.map(csvCell).join(",")).join("\r\n") + "\r\n";
}

export function tableWikitext(headers: string[], values: WikiCell[][], comment: string): string {
  function formatCell(value: WikiCell): string {
    if (value != null && typeof value === "object") {
      const display = wikiCell(value.display);
      return typeof value.sortValue === "number" && Number.isFinite(value.sortValue)
        ? `data-sort-value="${value.sortValue}" | ${display}` : display;
    }
    return wikiCell(value);
  }
  return [
    `<!-- ${comment.replace(/--/g, "—")} -->`,
    '{| class="wikitable sortable"',
    "! " + headers.map(wikiCell).join(" !! "),
    ...values.flatMap((row) => ["|-", "| " + row.map(formatCell).join(" || ")]),
    "|}",
  ].join("\n");
}

export function rankingCsv(rows: RankingRow[], metricLabel: string): string {
  const { headers, values } = rankingTable(rows, metricLabel);
  return tableCsv(headers, values);
}

export function rankingWikitext(rows: RankingRow[], metricLabel: string): string {
  const { headers, values } = rankingTable(rows, metricLabel);
  return tableWikitext(headers, values, "Draft data table: verify geography scope, ACS dataset vintage, units and citations before publishing.");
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
