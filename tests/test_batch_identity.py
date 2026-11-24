"""Tests immutable batch source identity, including duplicate rows."""
from src.pipeline.identity import identify_rows


def test_identical_source_reordered_preserves_id_multiset(spark):
    first = spark.createDataFrame([(1, 'a'), (1, 'a'), (2, 'b')], ['n', 'value'])
    second = spark.createDataFrame([(2, 'b'), (1, 'a'), (1, 'a')], ['n', 'value'])
    checksum = 'a' * 64
    ids1 = sorted(row['_event_id'] for row in identify_rows(first, checksum, 'yellow').collect())
    ids2 = sorted(row['_event_id'] for row in identify_rows(second, checksum, 'yellow').collect())
    assert ids1 == ids2
    assert len(set(ids1)) == 3
