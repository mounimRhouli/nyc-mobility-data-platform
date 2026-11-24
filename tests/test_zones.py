from src.analytics.download_zones import transform_coordinates


def test_geometry_transform_preserves_nested_polygon_structure():
    coords = [[[(1, 2), (3, 4), (1, 2)]]]
    assert transform_coordinates(coords, lambda x, y: (x + 10, y - 10)) == [
        [[[11, -8], [13, -6], [11, -8]]]]
