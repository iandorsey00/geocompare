"""Exact geographic reference selection with latitude-bounded candidate searches."""

from bisect import bisect_left, bisect_right
from math import degrees, isfinite, pi

EARTH_RADIUS_MILES = 3958.7613
NEARBY_RADIUS_MILES = 12.0


class ReferencePlaceIndex:
    """Index place latitudes; the existing distance function decides actual matches."""

    def __init__(self, places, distance_miles):
        records = []
        for order, place in enumerate(places):
            latitude = place.rc.get("latitude")
            longitude = place.rc.get("longitude")
            if latitude is None or longitude is None:
                continue
            if not (isfinite(latitude) and isfinite(longitude)):
                continue
            records.append((latitude, order, longitude, place))
        self.records = sorted(records, key=lambda record: record[:2])
        self.latitudes = [record[0] for record in self.records]
        self.distance_miles = distance_miles

    def candidates(self, latitude, radius):
        # Spherical distance is at least the absolute latitude difference.
        # A tiny tolerance prevents floating-point exclusion at the boundary.
        latitude_delta = degrees(radius / EARTH_RADIUS_MILES) + 1e-9
        start = bisect_left(self.latitudes, latitude - latitude_delta)
        end = bisect_right(self.latitudes, latitude + latitude_delta)
        return self.records[start:end]

    def choose(self, latitude, longitude):
        if not self.records or not (isfinite(latitude) and isfinite(longitude)):
            return None

        radius = NEARBY_RADIUS_MILES
        while True:
            nearest = None
            best_nearby = None
            for place_lat, order, place_lon, place in self.candidates(latitude, radius):
                distance = self.distance_miles(latitude, longitude, place_lat, place_lon)
                if distance > radius:
                    continue
                nearest_key = (distance, order)
                if nearest is None or nearest_key < nearest[0]:
                    nearest = (nearest_key, place)
                if distance <= NEARBY_RADIUS_MILES:
                    population = max(1.0, float(place.rc.get("population") or 0.0))
                    score = pow(population, 0.85) / max(distance, 0.75)
                    score_key = (score, population, -distance, -order)
                    if best_nearby is None or score_key > best_nearby[0]:
                        best_nearby = (score_key, place)
            if best_nearby is not None:
                return best_nearby[1]
            if nearest is not None:
                return nearest[1]
            # If no place is nearby, expand until the exact nearest place is
            # within the search radius. No point outside can then be closer.
            radius *= 2
            if radius > 2 * pi * EARTH_RADIUS_MILES:
                return None
