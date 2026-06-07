"""Bronze layer: raw invoice JPGs ingested as-is from the Blob landing container.

Auto Loader in binaryFile mode lands each image as one row (path, modificationTime,
length, content) plus an _ingested_at lineage column. Append-only — no parsing here;
silver owns all interpretation of the bytes.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("invoice_catalog")
LANDING_PATH = spark.conf.get("invoice_landing_path")


@dp.table(
    name=f"{CATALOG}.bronze.invoices_raw",
    comment="Raw invoice images (binary) ingested from the Blob landing container via Auto Loader.",
)
def invoices_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.{jpg,jpeg}")
        .load(LANDING_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
    )
