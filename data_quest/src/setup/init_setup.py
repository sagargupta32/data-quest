# Databricks notebook source
# DBTITLE 1,Setup widgets
# Job parameters come through as these widgets. The defaults are what a
# hand-run uses.
dbutils.widgets.text("dq_catalog", "data_quest_dev")
dbutils.widgets.text("dq_schema_bronze", "01_bronze")
dbutils.widgets.text("dq_schema_silver", "02_silver")
dbutils.widgets.text("dq_schema_gold", "03_gold")
dbutils.widgets.text("dq_schema_volume", "00_landing")
dbutils.widgets.text("dq_volume_name", "bls_gov")

CATALOG = dbutils.widgets.get("dq_catalog")
SCHEMA_BRONZE = dbutils.widgets.get("dq_schema_bronze")
SCHEMA_SILVER = dbutils.widgets.get("dq_schema_silver")
SCHEMA_GOLD = dbutils.widgets.get("dq_schema_gold")
SCHEMA_VOLUME = dbutils.widgets.get("dq_schema_volume")
VOLUME_NAME = dbutils.widgets.get("dq_volume_name")

# COMMAND ----------

# DBTITLE 1,Create catalog, schemas and volume
# Create everything the project needs, but only if it's not there yet.
# IF NOT EXISTS makes this safe to re-run.
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")

for schema in [SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD, SCHEMA_VOLUME]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    print(f"Created: {CATALOG}.{schema}")

# The landing volume: raw files sit here before the pipeline reads them.
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_VOLUME}.{VOLUME_NAME}")

# Two folders inside the volume: the BLS files and the population snapshots.
for folder in ["time_series_pr", "population_data"]:
    dbutils.fs.mkdirs(f"/Volumes/{CATALOG}/{SCHEMA_VOLUME}/{VOLUME_NAME}/{folder}")
    print(f"Created folder: {VOLUME_NAME}/{folder}")