import type { GeographySummary } from "./types";

export type LocationPoint = { latitude: number; longitude: number };

/** Route only clear address/coordinate inputs; leave ordinary place names and ZIP codes as search. */
export function isLocationQuery(query: string): boolean {
  const value = query.trim();
  return /^https?:\/\//i.test(value)
    || /^[-+]?\d+(?:\.\d+)?\s*[, ]\s*[-+]?\d+(?:\.\d+)?$/.test(value)
    || /^\d+\s+\S/.test(value);
}

export function geographyPoint(geography: GeographySummary): LocationPoint | null {
  const point = geography.coordinates;
  if (!point || !Number.isFinite(point.latitude) || !Number.isFinite(point.longitude)
    || Math.abs(point.latitude) > 90 || Math.abs(point.longitude) > 180) {
    return null;
  }
  return point;
}

export function coordinateQuery(point: LocationPoint): string {
  return `${point.latitude.toFixed(5)}, ${point.longitude.toFixed(5)}`;
}

/** Export reference points only; Google Earth can import this file without an API key. */
export function geographyKml(places: GeographySummary[]): string {
  function escapeXml(value: string): string {
    return value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&apos;");
  }

  const placemarks = places.flatMap((place) => {
    const point = geographyPoint(place);
    if (!point) return [];
    const label = escapeXml(place.display_name || place.name);
    return [`<Placemark><name>${label}</name><Point><coordinates>${point.longitude},${point.latitude},0</coordinates></Point></Placemark>`];
  });
  return [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<kml xmlns="http://www.opengis.net/kml/2.2"><Document>',
    '<name>GeoExplore reference points</name>',
    '<description>Public geographic reference points, not boundaries or individual addresses.</description>',
    ...placemarks,
    '</Document></kml>',
  ].join("\n");
}
