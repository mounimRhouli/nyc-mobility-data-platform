"""Stable IDs for an immutable monthly Parquet source."""
from pyspark.sql import Window
from pyspark.sql import functions as F


def identify_rows(df, source_checksum, vehicle):
    """Assign deterministic IDs while retaining duplicate identical rows.

    IDs are tied to the immutable file checksum. A revised source is a new
    version and must be handled through an explicit rebuild, not a blind append.
    """
    if len(source_checksum) != 64 or not all(c in '0123456789abcdef' for c in source_checksum):
        raise ValueError('source_checksum must be a lowercase SHA-256 digest')
    if '_id' in df.columns or '_event_id' in df.columns:
        raise ValueError('input must not already contain internal ID columns')
    names = sorted(df.columns)
    serialized = F.to_json(F.struct(*[F.col('`' + name.replace('`', '``') + '`').alias(name) for name in names]),
                           options={'ignoreNullFields': 'false'})
    df = df.withColumn('_row_hash', F.sha2(serialized, 256))
    window = Window.partitionBy('_row_hash').orderBy('_row_hash')
    df = df.withColumn('_duplicate_number', F.row_number().over(window))
    return (df.withColumn('_event_id', F.sha2(F.concat_ws('|', F.lit(vehicle),
                 F.lit(source_checksum), F.col('_row_hash'), F.col('_duplicate_number')), 256))
            .drop('_row_hash', '_duplicate_number'))
