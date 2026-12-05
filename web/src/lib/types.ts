export type ApiConfig = {
  baseUrl: string;
  georesolveBaseUrl: string;
};

export type GeographySummary = {
  name: string;
  display_name: string;
  canonical_name: string;
  sumlevel: string | null;
  state: string | null;
  geoid: string | null;
  population?: number | string | null;
  coordinates?: { latitude: number; longitude: number } | null;
  counties: string[];
  counties_display: string[];
};

export type GeographyProfile = GeographySummary & {
  metrics: Record<string, number | string | null>;
};

export type SearchResponse = {
  query: string;
  count: number;
  results: GeographySummary[];
};

export type RankingRow = {
  geography: GeographySummary;
  metric_label: string;
  metric_value: number | string | null;
};

export type RankingResponse = {
  data_identifier: string;
  metric_label: string;
  scope: string;
  count: number;
  results: RankingRow[];
};

export type NearestRow = {
  geography: GeographySummary;
  distance_miles: number;
  distance: number;
  distance_unit: string;
};

export type NearestResponse = {
  query: string;
  scope: string;
  count: number;
  results: NearestRow[];
};

export type SimilarityMode = "similar" | "similar-form";

export type SimilarityRow = {
  geography: GeographySummary;
  distance: number;
  differences?: { metric: string; share: number }[];
};

export type SimilarityResponse = {
  query: string;
  mode: SimilarityMode;
  count: number;
  results: SimilarityRow[];
};

export type StreetBias = "arterials" | "local-streets";

export type ResolveResponse = {
  query: string;
  count: number;
  results: string[];
};

export type SourceRow = {
  key: string;
  name: string;
  used_for: string;
  provider: string;
  notes: string;
};

export type SourcesResponse = {
  count: number;
  results: SourceRow[];
};

export type MapLinksResponse = {
  google_maps_url: string;
  google_street_view_url: string;
  google_street_view_point_source?: string | null;
};

export type GeoResolveGeography = {
  kind: string;
  name: string | null;
  geoid: string | null;
  summary_level: string;
  source_layer: string;
};

export type GeoResolveResult = {
  input: {
    address?: string;
    coordinates?: {
      latitude: number;
      longitude: number;
    };
  };
  matched_address: string | null;
  coordinates: {
    latitude: number;
    longitude: number;
  };
  geographies: Record<string, GeoResolveGeography | null>;
  geoids: Record<string, string | null>;
  metadata: {
    geocoder: string;
    geography_source: string;
    benchmark: string | null;
    vintage: string | null;
  };
};

export type RemotenessRow = {
  candidate: GeographySummary;
  nearest_match: GeographySummary;
  metric_label: string;
  candidate_value: number;
  nearest_match_value: number;
  distance_miles: number;
  distance: number;
  distance_unit: string;
};

export type RemotenessResponse = {
  data_identifier: string;
  threshold: string;
  target: "below" | "above";
  scope: string;
  count: number;
  results: RemotenessRow[];
};

export type LocalAverageRow = {
  candidate: GeographySummary;
  metric_label: string;
  candidate_value: number;
  local_average: number;
  neighbor_span_miles: number;
  neighbor_span: number;
  span_unit: string;
};

export type LocalAverageResponse = {
  data_identifier: string;
  scope: string;
  neighbors: number;
  count: number;
  results: LocalAverageRow[];
};

export type SearchParams = {
  q: string;
  n: number;
};

export type RemotenessParams = {
  data_identifier: string;
  threshold: string;
  target: "below" | "above";
  scope: string;
  where: string;
  n: number;
  county_population_min?: number;
  county_density_min?: number;
  one_per_county: boolean;
  official_labels: boolean;
  kilometers: boolean;
};

export type LocalAverageParams = {
  data_identifier: string;
  scope: string;
  where: string;
  n: number;
  neighbors: number;
  county_population_min?: number;
  county_density_min?: number;
  one_per_county: boolean;
  official_labels: boolean;
  kilometers: boolean;
};

export type SimilarityParams = {
  name: string;
  universe?: string;
  universes?: string;
  in_state?: string;
  in_county?: string;
  in_zcta?: string;
  n: number;
  official_labels?: boolean;
};

export type ResultKind = "search" | "remoteness" | "local-average";

export type SearchSelection = {
  kind: "search";
  item: GeographySummary;
};

export type RemotenessSelection = {
  kind: "remoteness";
  item: RemotenessRow;
};

export type LocalAverageSelection = {
  kind: "local-average";
  item: LocalAverageRow;
};

export type SelectedRow =
  | SearchSelection
  | RemotenessSelection
  | LocalAverageSelection;

export type DatasetProvenance = {
  kind: "acs_5year" | "synthetic" | "unknown";
  acs_start_year: number | null;
  acs_end_year: number | null;
  gazetteer_year: number | null;
  acs_layout: "table" | "sequence" | null;
  research_available: boolean;
  family_income_available: boolean;
};

export type ResearchField = {
  key: string;
  label: string;
  unit: string;
  source: string;
};

export type ResearchUniverse = "states" | "counties" | "places" | "tracts";

export type DatasetCatalog = {
  dataset: DatasetProvenance;
  research_fields: ResearchField[];
  universes: ResearchUniverse[];
  max_rows: number;
};

export type ResearchTableRow = {
  name: string;
  geoid: string;
  state: string;
  values: Record<string, number | string | null>;
};

export type ResearchTable = {
  dataset: DatasetProvenance;
  scope: { universe: ResearchUniverse; state: string | null };
  sort: { field: string; direction: "asc" | "desc" };
  fields: ResearchField[];
  count: number;
  complete: boolean;
  rows: ResearchTableRow[];
};
