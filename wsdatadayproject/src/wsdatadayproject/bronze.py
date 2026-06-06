"""Bronze layer logic: raw orders land append-only with lineage columns.

DataFrame-in/DataFrame-out only — no reads, writes, or side effects.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """Attach lineage columns to a raw Auto Loader stream.

    - _ingested_at: when this batch was processed
    - _source_file: which landing file each record came from (via the file metadata column)
    """
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.col("_metadata.file_path")
    )
