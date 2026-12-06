import type { ResearchField } from "./types";

type ResearchValue = string | number | null | undefined;

const wholeNumber = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const decimal = new Intl.NumberFormat("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
const landArea = new Intl.NumberFormat("en-US", { maximumFractionDigits: 3 });
const dollars = new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", minimumFractionDigits: 0, maximumFractionDigits: 0,
});

function boundary(value: ResearchValue) {
  return typeof value === "string" ? /^(\d+)([+-])$/.exec(value) : null;
}

/** Human-facing formatting only. CSV exports retain the original source values. */
export function formatResearchValue(field: ResearchField, value: ResearchValue): string {
  if (value == null) return "—";
  const interval = boundary(value);
  const number = interval ? Number(interval[1]) : value;
  if (typeof number !== "number" || !Number.isFinite(number)) return String(value);
  const formatter = field.unit === "USD" ? dollars
    : field.key === "median_age" || field.key === "population_density" ? decimal
    : field.key === "land_area" ? landArea : wholeNumber;
  return formatter.format(number) + (interval?.[2] ?? "");
}

/** Preserve numeric ordering of open-ended median intervals in sortable wiki drafts. */
export function researchSortValue(value: ResearchValue): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  const interval = boundary(value);
  return interval ? Number(interval[1]) + (interval[2] === "+" ? 1 : -1) : undefined;
}
