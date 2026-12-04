# the import
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import DataFrame

@dp.materialized_view(name="race_scraper_website_targets_latest",
                      table_properties = {"delta.feature.timestampNtz": "supported"})
def race_scraper_website_targets_latest() -> DataFrame:
    bronze = spark.read.table("bronze.race_scraper_website_targets")
    latest = bronze.agg(F.max("source_file").alias("source_file"))
    return bronze.join(latest, "source_file", "left_semi")

dp.create_streaming_table(
  name = "silver.race_scraper_website_targets",
  table_properties = {
    "delta.feature.timestampNtz": "supported"
  }
)

dp.create_auto_cdc_from_snapshot_flow(
  target = "silver.race_scraper_website_targets",
  source = "race_scraper_website_targets_latest",
  keys = ["id"],
  stored_as_scd_type = "1"
)