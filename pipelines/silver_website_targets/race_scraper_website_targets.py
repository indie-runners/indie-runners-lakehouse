# the import
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import DataFrame

def next_snapshot(latest_version):
    # 1. bronze, with a version number taken from the file name
    stamp = F.regexp_extract("source_file", r"(\d{8}_\d{6})", 1)
    bronze = (
        spark.read.table("bronze.race_scraper_website_targets")
        .withColumn("version", F.regexp_replace(stamp, "_", "").cast("long"))
    )

    # 2. the smallest version that is newer than the last one processed
    if latest_version is None:
        candidates = bronze
    else:
        candidates = bronze.filter(F.col("version") > latest_version)
    next_version = candidates.agg(F.min("version")).first()[0]

    # 3. nothing newer: tell the flow to stop
    if next_version is None:
        return None

    # 4. the rows of that one snapshot, and its version
    snapshot = bronze.filter(F.col("version") == next_version).drop("version")
    return (snapshot, next_version)

dp.create_streaming_table(
  name = "silver.race_scraper_website_targets",
  table_properties = {
    "delta.feature.timestampNtz": "supported"
  }
)

dp.create_auto_cdc_from_snapshot_flow(
  target = "silver.race_scraper_website_targets",
  source = next_snapshot,
  keys = ["id"],
  stored_as_scd_type = 2,
  track_history_except_column_list = ["last_scraped", "source_file", "ingested_at"]
)