from importlib.resources import files


def test_bundled_neighborhood_seed_is_available():
    """The seed must be available in both editable and installed packages."""
    seed = files("geocompare").joinpath("reference", "neighborhoods_seed.geojson")
    assert seed.is_file()
