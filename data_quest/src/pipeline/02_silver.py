# Databricks notebook source
# DBTITLE 1,Silver layer overview
# MAGIC %md
# MAGIC # Silver layer
# MAGIC
# MAGIC Silver is the cleaning layer: bronze kept everything as raw strings, silver
# MAGIC trims, casts and de-duplicates. Three tables:
# MAGIC
# MAGIC | table | contents |
# MAGIC | --- | --- |
# MAGIC | `pr_observations` | one typed row per (series_id, year, period) |
# MAGIC | `pr_series_dim` | series catalogue with a readable `series_description` |
# MAGIC | `population_annual` | one row per year of US population |
# MAGIC
# MAGIC Why materialized views: everything here is a whole-table operation (trim,
# MAGIC cast, dedup) and the data is small, so recomputing the full table on every
# MAGIC update is the simplest thing that stays correct.
# MAGIC
# MAGIC Dedup: when a source file is re-published, the same record can land more
# MAGIC than once. Each group of duplicates is ranked newest-first by `_loaded_at`
# MAGIC and only the winner is kept. Never a random pick.

# COMMAND ----------

# MAGIC %md
# MAGIC By design silver isn't meant to mirror bronze 1:1. Bronze has 13 raw tables because it's one table per landed file, keeping everything as raw strings. Silver collapses those into the three typed, cleaned data products the pipeline actually needs:
# MAGIC
# MAGIC | Silver table | What it absorbs from bronze |
# MAGIC | --- | --- |
# MAGIC | `pr_observations` | `raw_pr_current` trimmed, cast, deduped observations |
# MAGIC | `pr_series_dim` | `raw_pr_series` **plus the 5 dictionary files** (`pr_sector`, `pr_measure`, `pr_duration`, `pr_class`, `pr_seasonal`) the dictionaries are left-joined in to build the readable `series_description`, so they don't get their own silver tables |
# MAGIC | `population_annual` | `raw_population` daily snapshots collapsed to one row per (year, nation) |
# MAGIC
# MAGIC The remaining bronze tables `raw_pr_full_history`, `raw_pr_period`, `raw_pr_footnote`, `raw_pr_notes`, `raw_pr_contacts` are reference/metadata files from the BLS folder that none of the gold questions need, so they stay raw in bronze (landed and preserved, but not materialized as cleaned copies nobody would consume).
# MAGIC
# MAGIC So: 13 bronze tables fold down to 3 silver products 2 from the BLS PR survey (facts + enriched dimension), 1 from population. Each dictionary lookup exists only to enrich `pr_series_dim`, and gold then denormalizes everything into `bls_observations` + `us_population_annual`.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Layer configuration and latest-wins dedup helper
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

# Row-level checks; these only work inside the pipeline.
expect = dp.expect
expect_or_drop = dp.expect_or_drop
expect_all_or_drop = dp.expect_all_or_drop


def pipeline_conf(key, fallback):
    """Read a pipeline configuration key, falling back outside the pipeline."""
    try:
        return spark.conf.get(key, fallback)
    except Exception:
        return fallback


CATALOG_NAME = pipeline_conf("dq.catalog", "data_quest_dev")
BRONZE_SCHEMA = pipeline_conf("dq.bronze_schema", "01_bronze")
SILVER_SCHEMA = pipeline_conf("dq.silver_schema", "02_silver")


def bronze(table_name):
    """Fully qualified name of a bronze table."""
    return f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"


# audit columns out of bronze; keep_latest_by_key uses them to tell which
# landed copy of a record is the newest
AUDIT_COLUMNS = ["_loaded_at", "_origin_path"]


def keep_latest_by_key(df, key_columns):
    """Keep only the newest copy of each key.

    The loaders republish files in place and bronze re-reads them, so the
    same record can be present several times. Rank the copies by _loaded_at
    (when the update landed) with _origin_path (which file it came from) as
    the tie-break and keep rank 1. dropDuplicates would pick an arbitrary
    winner; I'd rather have a rule.
    """
    ordering = Window.partitionBy(*key_columns).orderBy(
        F.col("_loaded_at").desc(), F.col("_origin_path").desc()
    )
    return (
        df.withColumn("_version_rank", F.row_number().over(ordering))
        .where(F.col("_version_rank") == 1)
        .drop("_version_rank")
    )

# COMMAND ----------

# DBTITLE 1,pr_observations
# MAGIC %md
# MAGIC ## `pr_observations`
# MAGIC
# MAGIC Cleans `raw_pr_current`:
# MAGIC
# MAGIC * trims the space padding BLS ships in every field (`PRS30006032      ` ->
# MAGIC   `PRS30006032`),
# MAGIC * casts `year` to int and `value` to double,
# MAGIC * drops rows with a missing key, an implausible year, or a malformed period
# MAGIC   code (`Q01`-`Q05`, the only period codes this survey publishes),
# MAGIC * keeps rows whose `value` is null at warn level: a missing value is
# MAGIC   information ("no observation published"), not garbage, and gold's
# MAGIC   aggregations skip nulls anyway,
# MAGIC * keeps the latest version when bronze re-landed a record from a republished
# MAGIC   file, carrying the audit columns through for provenance.

# COMMAND ----------

# DBTITLE 1,raw_pr_current -> pr_observations
@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.pr_observations",
    comment="Typed BLS productivity observations: one row per (series_id, year, period), latest landed version wins.",
)
@expect_all_or_drop(
    {
        "series_id_is_present": "series_id IS NOT NULL AND series_id != ''",
        "year_is_plausible": "year BETWEEN 1900 AND 2100",
        "period_is_quarter_code": "period RLIKE '^Q0[1-5]$'",
    }
)
@expect("value_cast_succeeded", "value IS NOT NULL")
def pr_observations():
    typed = spark.read.table(bronze("raw_pr_current")).select(
        F.trim(F.col("series_id")).alias("series_id"),
        F.col("year").cast("int").alias("year"),
        F.trim(F.col("period")).alias("period"),
        F.col("value").cast("double").alias("value"),
        F.trim(F.col("footnote_codes")).alias("footnote_codes"),
        *AUDIT_COLUMNS,
    )
    return keep_latest_by_key(typed, ["series_id", "year", "period"])

# COMMAND ----------

# DBTITLE 1,pr_series_dim
# MAGIC %md
# MAGIC ## `pr_series_dim`
# MAGIC
# MAGIC `pr.series` on its own is nearly useless to a reader: `PRS30006032` is just a
# MAGIC string of codes. This view resolves every code against the dictionary files
# MAGIC BLS ships in the same folder (`pr.sector`, `pr.measure`, `pr.duration`,
# MAGIC `pr.class`, `pr.seasonal`) and composes a `series_description` a non-BLS
# MAGIC reader can understand at a glance, e.g.
# MAGIC
# MAGIC `Manufacturing | Hours worked, % Change from previous quarter, All workers, Seasonal Adjusted`
# MAGIC
# MAGIC BLS's own label for the series, `series_title`, is carried through too.
# MAGIC Every join is a left join with a text fallback, so an unknown code degrades
# MAGIC the description instead of dropping the series. The seasonal flag is also
# MAGIC resolved from `pr.seasonal`, so the wording lives in BLS's data and not
# MAGIC hardcoded in this notebook.

# COMMAND ----------

# DBTITLE 1,raw_pr_series -> pr_series_dim
def resolved_dictionary(table_name, code_column, text_column):
    """A bronze lookup table reduced to its trimmed (code, text) pair."""
    return spark.read.table(bronze(table_name)).select(
        F.trim(F.col(code_column)).alias(code_column),
        F.trim(F.col(text_column)).alias(text_column),
    )


@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.pr_series_dim",
    comment="Series catalogue with codes resolved into a human-readable series_description.",
)
@expect_or_drop("series_id_is_present", "series_id IS NOT NULL AND series_id != ''")
def pr_series_dim():
    series = spark.read.table(bronze("raw_pr_series")).select(
        F.trim(F.col("series_id")).alias("series_id"),
        F.trim(F.col("sector_code")).alias("sector_code"),
        F.trim(F.col("class_code")).alias("class_code"),
        F.trim(F.col("measure_code")).alias("measure_code"),
        F.trim(F.col("duration_code")).alias("duration_code"),
        F.trim(F.col("seasonal")).alias("seasonal"),
        F.trim(F.col("series_title")).alias("series_title"),
    )
    sector = resolved_dictionary("raw_pr_sector", "sector_code", "sector_name")
    measure = resolved_dictionary("raw_pr_measure", "measure_code", "measure_text")
    duration = resolved_dictionary("raw_pr_duration", "duration_code", "duration_text")
    worker_class = resolved_dictionary("raw_pr_class", "class_code", "class_text")
    seasonal = resolved_dictionary("raw_pr_seasonal", "Seasonal_code", "Seasonal_text")

    enriched = (
        series.join(sector, "sector_code", "left")
        .join(measure, "measure_code", "left")
        .join(duration, "duration_code", "left")
        .join(worker_class, "class_code", "left")
        .join(seasonal, F.col("seasonal") == F.col("Seasonal_code"), "left")
    )

    sector_text = F.coalesce(F.col("sector_name"), F.lit("Unknown sector"))
    measure_text = F.coalesce(F.col("measure_text"), F.lit("Unknown measure"))
    class_text = F.coalesce(F.col("class_text"), F.lit("Unknown worker class"))
    seasonal_text = F.coalesce(F.col("Seasonal_text"), F.lit(""))
    duration_text = F.coalesce(F.col("duration_text"), F.lit(""))

    return enriched.select(
        "series_id",
        "series_title",
        "sector_code",
        sector_text.alias("sector_name"),
        "measure_code",
        measure_text.alias("measure_text"),
        "class_code",
        class_text.alias("class_text"),
        "seasonal",
        seasonal_text.alias("seasonal_text"),
        F.concat_ws(
            " | ",
            sector_text,
            F.concat_ws(", ", measure_text, duration_text, class_text, seasonal_text),
        ).alias("series_description"),
    )

# COMMAND ----------

# DBTITLE 1,population_annual
# MAGIC %md
# MAGIC ## `population_annual`
# MAGIC
# MAGIC The loader writes one full snapshot per day, so bronze can hold the same
# MAGIC year several times (once per snapshot file). Silver keeps just one row per
# MAGIC (year, nation): the value from the newest snapshot.
# MAGIC
# MAGIC Column names are exactly the API's own (`Year`, `Population`, `Nation`). If
# MAGIC the API ever changes its field names, this table breaks loudly. That's on
# MAGIC purpose: I'd rather the change gets noticed than silently matches nothing.
# MAGIC
# MAGIC One wrinkle: bronze lands JSON numbers as text, and the API's population is
# MAGIC a decimal number, so it arrives looking like `3.16128839E8`. Text like that
# MAGIC can't be cast straight to a whole number (the cast quietly gives null), so
# MAGIC it goes through `double` first. Anything still null afterwards is bad data
# MAGIC and is dropped by the expectation below.

# COMMAND ----------

# DBTITLE 1,raw_population -> population_annual
@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.population_annual",
    comment="Annual US population: one row per (year, nation), latest DataUSA snapshot wins.",
)
@expect_all_or_drop(
    {
        "year_is_present": "year IS NOT NULL",
        "population_is_positive": "population IS NOT NULL AND population > 0",
    }
)
def population_annual():
    typed = spark.read.table(bronze("raw_population")).select(
        F.col("Year").cast("int").alias("year"),
        F.col("Population").cast("double").cast("long").alias("population"),
        F.trim(F.col("Nation")).alias("nation"),
        *AUDIT_COLUMNS,
    )
    # (year, nation) key collapses the overlapping daily snapshots and
    # keeps this correct if the API ever returns more granular geographies
    # than Nation level.
    return keep_latest_by_key(typed, ["year", "nation"]).drop(*AUDIT_COLUMNS)