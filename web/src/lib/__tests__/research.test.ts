import { describe, expect, it } from "vitest";
import { datasetLabel, researchCsv, researchWikitext } from "../research-export";
import type { ResearchField, ResearchTable } from "../types";
import { formatResearchValue, researchSortValue } from "../research-format";

const table: ResearchTable = {
  dataset: {
    kind: "acs_5year", acs_start_year: 2020, acs_end_year: 2024,
    gazetteer_year: 2024, acs_layout: "table", research_available: true,
    family_income_available: false,
  },
  scope: { universe: "places", state: "CA" },
  sort: { field: "name", direction: "asc" },
  fields: [{ key: "median_family_income", label: "Median family income", unit: "USD", source: "ACS B19113_001E" }],
  count: 2,
  complete: true,
  rows: [
    { name: "Example | City", geoid: "1600000US0000001", state: "CA", values: { median_family_income: null } },
    { name: "Sample City", geoid: "1600000US0000002", state: "CA", values: { median_family_income: "250000+" } },
  ],
};

describe("public research exports", () => {
  it("includes all rows and recorded source years in a CSV", () => {
    const csv = researchCsv(table);
    expect(csv).toContain("ACS B19113_001E");
    expect(csv).toContain('"CA","","acs_5year","2020","2024","2024"');
    expect(csv).toContain("Sample City");
    expect(csv).toContain('"CA","250000+","acs_5year"');
    expect(csv).not.toContain("$250,000");
    expect(csv.trim().split("\r\n")).toHaveLength(3);
  });

  it("records the exact scope and safely formats missing estimates in wiki drafts", () => {
    const wiki = researchWikitext(table);
    expect(wiki).toContain("ACS 2020–2024");
    expect(wiki).toContain("places, CA; 2 rows");
    expect(wiki).toContain("Example &#124; City");
    expect(wiki).toContain("|| —");
    expect(wiki).toContain("B19113_001E");
    expect(wiki).toContain('data-sort-value="250001" | $250,000+');
  });

  it("does not invent a vintage when one was not recorded", () => {
    expect(datasetLabel({ ...table.dataset, kind: "unknown" })).toBe("ACS vintage not recorded");
    expect(datasetLabel({ ...table.dataset, kind: "synthetic" })).toBe("Illustrative test dataset");
  });
});

describe("human-readable research values", () => {
  const field = (key: string, unit: string): ResearchField => ({ key, unit, label: key, source: "ACS" });
  it("formats people, dollar amounts, decimals and missing values", () => {
    expect(formatResearchValue(field("population", "people"), 830235)).toBe("830,235");
    expect(formatResearchValue(field("median_household_income", "USD"), 140970)).toBe("$140,970");
    expect(formatResearchValue(field("land_area", "square miles"), 46.706)).toBe("46.706");
    expect(formatResearchValue(field("population_density", "people per sq mi"), 17778.1)).toBe("17,778.1");
    expect(formatResearchValue(field("median_age", "years"), 40)).toBe("40.0");
    expect(formatResearchValue(field("population", "people"), 0)).toBe("0");
    expect(formatResearchValue(field("median_household_income", "USD"), null)).toBe("—");
  });
  it("displays published boundaries and preserves their numerical sort keys", () => {
    const income = field("median_family_income", "USD");
    expect(formatResearchValue(income, "250000+")).toBe("$250,000+");
    expect(formatResearchValue(income, "2500-")).toBe("$2,500-");
    expect(researchSortValue("250000+")).toBe(250001);
    expect(researchSortValue("2500-")).toBe(2499);
    expect(researchSortValue(null)).toBeUndefined();
  });
});
