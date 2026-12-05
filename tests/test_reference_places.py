"""The indexed ZIP naming lookup preserves the previous full-scan scoring."""

import random
from types import SimpleNamespace

from geocompare.database.Database import Database
from geocompare.database.reference_places import ReferencePlaceIndex


def place(latitude, longitude, population):
    return SimpleNamespace(
        rc={"latitude": latitude, "longitude": longitude, "population": population}
    )


def exhaustive(places, distance_fn, latitude, longitude):
    distances = [
        (distance_fn(latitude, longitude, p.rc["latitude"], p.rc["longitude"]), p) for p in places
    ]
    nearby = [(distance, p) for distance, p in distances if distance <= 12]
    if nearby:
        return max(
            nearby,
            key=lambda item: (
                max(1, item[1].rc["population"]) ** 0.85 / max(item[0], 0.75),
                item[1].rc["population"],
                -item[0],
            ),
        )[1]
    return min(distances, key=lambda item: item[0])[1]


def test_index_matches_exhaustive_scoring_and_nearest_fallback():
    rng = random.Random(73)
    distance = Database.__new__(Database)._haversine_miles
    places = [
        place(rng.uniform(25, 49), rng.uniform(-124, -66), rng.randrange(1, 500000))
        for _ in range(1000)
    ]
    # Extra nearby small and large cities, plus a dateline-crossing match.
    places += [
        place(37.5, -122.4, 2000),
        place(37.6, -122.4, 200000),
        place(55.0, -179.95, 2500),
    ]
    queries = [(37.5, -122.4), (55.0, 179.95), (60.0, -140.0)]
    queries += [(rng.uniform(25, 49), rng.uniform(-124, -66)) for _ in range(100)]
    index = ReferencePlaceIndex(places, distance)
    for latitude, longitude in queries:
        assert index.choose(latitude, longitude) is exhaustive(
            places, distance, latitude, longitude
        )


def test_index_avoids_unnecessary_distance_calculations():
    calls = 0
    distance = Database.__new__(Database)._haversine_miles

    def counting_distance(*args):
        nonlocal calls
        calls += 1
        return distance(*args)

    places = [place(i / 100, 0, 100) for i in range(1000)]
    index = ReferencePlaceIndex(places, counting_distance)
    assert index.choose(5, 0) is places[500]
    assert calls < len(places) // 10
