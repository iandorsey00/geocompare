import { describe, expect, it } from "vitest";
import { coordinateQuery, geographyKml, geographyPoint, isLocationQuery } from "../explore";
import { rankingCsv, rankingWikitext } from "../table-export";
import type { GeographySummary, RankingRow } from "../types";

const place: GeographySummary = {
  name: "Example | [[City]]", display_name: "Example City", canonical_name: "Example City",
  sumlevel: "160", state: "CA", geoid: "1600000US0000001", population: 1000,
  coordinates: { latitude: 37.123456, longitude: -122.5 }, counties: [], counties_display: [],
};

describe("exploration inputs", () => {
  it("distinguishes places and ZIP codes from coordinate and address inputs", () => {
    for (const query of ["San Francisco", "Census Tract 12", "94103"]) expect(isLocationQuery(query)).toBe(false);
    for (const query of ["37.77, -122.42", "123 Example Avenue", "https://maps.example.com/coordinates"]) expect(isLocationQuery(query)).toBe(true);
  });

  it("exports mapped points as Google Earth-compatible KML", () => {
    const kml = geographyKml([place, { ...place, coordinates: null }]);
    expect(kml).toContain("<coordinates>-122.5,37.123456,0</coordinates>");
    expect(kml.match(/<Placemark>/g)).toHaveLength(1);
    expect(geographyKml([{ ...place, display_name: "A & B" }])).toContain("A &amp; B");
  });

  it("exposes only valid mapped coordinates", () => {
    expect(coordinateQuery(geographyPoint(place)!)).toBe("37.12346, -122.50000");
    expect(geographyPoint({ ...place, coordinates: { latitude: 91, longitude: 0 } })).toBeNull();
    expect(geographyPoint({ ...place, coordinates: undefined })).toBeNull();
  });
});

describe("deterministic table exports", () => {
  const rows: RankingRow[] = [{ geography: place, metric_label: "Income", metric_value: "$12,345" }];
  it("quotes CSV fields and preserves numbers", () => {
    const csv = rankingCsv(rows, "Income");
    expect(csv).toContain('"Income"');
    expect(csv).toContain('"$12,345"');
    expect(rankingCsv([{ ...rows[0], geography: { ...place, name: "=SUM(A1)" } }], "Income")).toContain("'=SUM(A1)");
  });
  it("escapes wiki syntax and reminds the author to verify sources", () => {
    const wiki = rankingWikitext(rows, "Income");
    expect(wiki).toContain('{| class="wikitable sortable"');
    expect(wiki).toContain("Example &#124; &#91;&#91;City&#93;&#93;");
    expect(wiki).toContain("verify geography scope");
  });
});
