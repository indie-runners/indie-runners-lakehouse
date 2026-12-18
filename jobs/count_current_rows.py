# Databricks notebook source
schema = dbutils.widgets.get("schema")

current_rows = spark.sql(f"""
    SELECT count(*)
    FROM indie_runners.{schema}.race_scraper_website_targets
    WHERE __END_AT IS NULL
""").first()[0]

print(f"current rows in {schema}: {current_rows}")
dbutils.jobs.taskValues.set(key="current_rows", value=current_rows)
dbutils.notebook.exit(f"current rows in {schema}: {current_rows}")