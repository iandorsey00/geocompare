import { describe, expect, it } from "vitest";
import { datasetLabel, researchCsv, researchWikitext } from "../research-export";
import type { ResearchTable } from "../types";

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
    { name: "Sample City", geoid: "1600000US0000002", state: "CA", values: { median_family_income: 250001 } },
  ],
};

describe("public research exports", () => {
  it("includes all rows and recorded source years in a CSV", () => {
    const csv = researchCsv(table);
    expect(csv).toContain("ACS B19113_001E");
    expect(csv).toContain('"CA","","acs_5year","2020","2024","2024"');
    expect(csv).toContain("Sample City");
    expect(csv.trim().split("\r\n")).toHaveLength(3);
  });

  it("records the exact scope and safely formats missing estimates in wiki drafts", () => {
    const wiki = researchWikitext(table);
    expect(wiki).toContain("ACS 2020–2024");
    expect(wiki).toContain("places, CA; 2 rows");
    expect(wiki).toContain("Example &#124; City");
    expect(wiki).toContain("|| —");
    expect(wiki).toContain("B19113_001E");
  });

  it("does not invent a vintage when one was not recorded", () => {
    expect(datasetLabel({ ...table.dataset, kind: "unknown" })).toBe("ACS vintage not recorded");
    expect(datasetLabel({ ...table.dataset, kind: "synthetic" })).toBe("Illustrative test dataset");
  });
});
