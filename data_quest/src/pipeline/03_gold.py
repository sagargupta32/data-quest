# Databricks notebook source
# DBTITLE 1,Gold layer overview
# MAGIC %md
# MAGIC # Gold layer
# MAGIC
# MAGIC Gold is not one table per question. It's two tables at the natural grain of
# MAGIC the data, built so any question of this shape can be answered with a plain
# MAGIC query — including the three from the assessment brief:
# MAGIC
# MAGIC | table | grain |
# MAGIC | --- | --- |
# MAGIC | `us_population_annual` | one row per year of US population |
# MAGIC | `bls_observations` | one row per BLS observation, with readable series labels |
# MAGIC
# MAGIC * the population question (mean / std dev over 2013-2018) is a filter plus
# MAGIC   `avg` / `stddev` over `us_population_annual`,
# MAGIC * the best-year question is a sum over the real quarters of
# MAGIC   `bls_observations`, followed by a per-series max,
# MAGIC * the focused-series question is a filter on `bls_observations`, left
# MAGIC   joined to `us_population_annual` on year.
# MAGIC
# MAGIC The example queries live in the last cell of this notebook, so the
# MAGIC conventions the brief leaves open are written down somewhere.
# MAGIC
# MAGIC Why PySpark only: silver is already DataFrame code, the two tables share a
# MAGIC config cell, and one language keeps the pipeline easy to follow. The answer
# MAGIC queries at the end are PySpark too, so a reader can copy them straight into
# MAGIC a notebook.

# COMMAND ----------

# DBTITLE 1,Layer configuration
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Row-level checks; these only work inside the pipeline.
expect_all_or_drop = dp.expect_all_or_drop


def pipeline_conf(key, fallback):
    try:
        return spark.conf.get(key, fallback)
    except Exception:
        return fallback


CATALOG_NAME = pipeline_conf("dq.catalog", "data_quest_dev")
SILVER_SCHEMA = pipeline_conf("dq.silver_schema", "02_silver")
GOLD_SCHEMA = pipeline_conf("dq.gold_schema", "03_gold")


def silver(table_name):
    """Fully qualified name of a silver table."""
    return f"{CATALOG_NAME}.{SILVER_SCHEMA}.{table_name}"


# Q05 is BLS's annual-average marker, not a real quarter; counting it in a
# "sum of quarters" would count the year twice (checked against pr.period).
QUARTER_PERIODS = ("Q01", "Q02", "Q03", "Q04")

# COMMAND ----------

# DBTITLE 1,us_population_annual
# MAGIC %md
# MAGIC ## `us_population_annual`
# MAGIC
# MAGIC A straight, curated copy of silver's population table: one row per year,
# MAGIC just the columns a reader wants. Silver's audit columns (`_loaded_at`,
# MAGIC `_origin_path`) are ingestion bookkeeping, not analysis data, so they stop
# MAGIC here.
# MAGIC
# MAGIC Any window statistic over US population is now one filter away: a mean, a
# MAGIC standard deviation, a decade total, whatever the next question turns out
# MAGIC to be.

# COMMAND ----------

# DBTITLE 1,us_population_annual (PySpark)
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.us_population_annual",
    comment="Annual US population, one row per (year, nation), ready for any year-window statistic.",
)
@expect_all_or_drop(
    {
        "year_is_present": "year IS NOT NULL",
        "population_is_positive": "population IS NOT NULL AND population > 0",
    }
)
def us_population_annual():
    return spark.read.table(silver("population_annual")).select(
        "year",
        "nation",
        "population",
    )

# COMMAND ----------

# DBTITLE 1,bls_observations
# MAGIC %md
# MAGIC ## `bls_observations`
# MAGIC
# MAGIC The workhorse table: every BLS observation at its natural grain, one row per
# MAGIC (series_id, year, period), with the series catalogue joined on so a reader
# MAGIC never has to know what `PRS30006032` means:
# MAGIC
# MAGIC * `series_title` — BLS's own label for the series,
# MAGIC * `series_description` — the plain-English label silver composes from the
# MAGIC   dictionary files (sector, measure, worker class, seasonal adjustment),
# MAGIC * `sector_name` / `measure_text` / `class_text` / `seasonal_text` — the same
# MAGIC   pieces kept separate, so questions can group or filter by one of them.
# MAGIC
# MAGIC `period` is BLS's own code. `Q01`-`Q04` are the real quarters and get a
# MAGIC matching `quarter` number (1-4); `Q05` is BLS's annual-average marker, which
# MAGIC is kept — it's published data — but leaves `quarter` null, so any
# MAGIC "sum of quarters" question just filters `quarter IS NOT NULL` and never
# MAGIC counts a year twice.

# COMMAND ----------

# DBTITLE 1,bls_observations (PySpark)
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.bls_observations",
    comment="BLS series observations at natural grain (series_id, year, period), with human-readable series labels.",
)
@expect_all_or_drop(
    {
        "series_id_is_present": "series_id IS NOT NULL AND series_id != ''",
        "year_is_plausible": "year BETWEEN 1900 AND 2100",
        "period_is_quarter_code": "period RLIKE '^Q0[1-5]$'",
    }
)
def bls_observations():
    observations = spark.read.table(silver("pr_observations")).select(
        "series_id",
        "year",
        "period",
        "value",
    )
    catalogue = spark.read.table(silver("pr_series_dim")).select(
        "series_id",
        "series_title",
        "series_description",
        "sector_name",
        "measure_text",
        "class_text",
        "seasonal_text",
    )
    # real quarters get a number; the Q05 annual-average marker stays null
    quarter_number = F.when(
        F.col("period").isin(list(QUARTER_PERIODS)),
        F.substring(F.col("period"), 3, 1).cast("int"),
    )

    return (
        observations
        .join(catalogue, "series_id", "left")
        .select(
            "series_id",
            "series_title",
            "series_description",
            "sector_name",
            "measure_text",
            "class_text",
            "seasonal_text",
            "year",
            "period",
            quarter_number.alias("quarter"),
            "value",
        )
    )

# COMMAND ----------

# DBTITLE 1,Answering the brief from gold
# MAGIC %md
# MAGIC ## Answering the assessment brief from these two tables
# MAGIC
# MAGIC Nothing below is pipeline code — these are the queries a reader (or a Genie
# MAGIC space) runs against the gold tables. They're PySpark, so they can be copied
# MAGIC straight into a notebook; swap `data_quest_dev` for `data_quest_prod` when
# MAGIC reading from prod.
# MAGIC
# MAGIC ```python
# MAGIC from pyspark.sql import Window
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC gold = "data_quest_dev.03_gold"
# MAGIC bls = spark.table(f"{gold}.bls_observations")
# MAGIC population = spark.table(f"{gold}.us_population_annual")
# MAGIC ```
# MAGIC
# MAGIC **Q1 — mean and standard deviation of the annual US population, 2013-2018.**
# MAGIC
# MAGIC The six years are treated as a *sample*, so the sample standard deviation
# MAGIC (divide by N-1) is the one reported; the population version sits next to it
# MAGIC so the difference is visible instead of hidden.
# MAGIC
# MAGIC ```python
# MAGIC population.where(F.col("year").between(2013, 2018)).agg(
# MAGIC     F.count(F.lit(1)).alias("years_included"),
# MAGIC     F.avg("population").alias("mean_population"),
# MAGIC     F.stddev_samp("population").alias("stdev_samp"),
# MAGIC     F.stddev_pop("population").alias("stdev_pop"),
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC **Q2 — each series's best year (largest summed quarterly `value`).**
# MAGIC
# MAGIC Only real quarters count (`quarter IS NOT NULL` keeps Q05 out). If two
# MAGIC years tie, the later one wins: if BLS revisions keep two years level, the
# MAGIC more recently published year is the answer.
# MAGIC
# MAGIC ```python
# MAGIC yearly_totals = (
# MAGIC     bls.where(F.col("quarter").isNotNull())
# MAGIC     .groupBy("series_id", "series_description", "year")
# MAGIC     .agg(F.sum("value").alias("yearly_total"))
# MAGIC )
# MAGIC best_year = (
# MAGIC     yearly_totals.withColumn(
# MAGIC         "rank",
# MAGIC         F.row_number().over(
# MAGIC             Window.partitionBy("series_id").orderBy(
# MAGIC                 F.col("yearly_total").desc(),
# MAGIC                 F.col("year").desc(),
# MAGIC             )
# MAGIC         ),
# MAGIC     )
# MAGIC     .where(F.col("rank") == 1)
# MAGIC     .drop("rank")
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC **Q3 — `PRS30006032`, `Q01`: the value each year, with that year's
# MAGIC population.**
# MAGIC
# MAGIC A left join, per the brief's "where available": the population series starts
# MAGIC in 2013 but the BLS series starts in 1995, so the earlier years just show a
# MAGIC null population instead of the row disappearing.
# MAGIC
# MAGIC ```python
# MAGIC focus = bls.where(
# MAGIC     (F.col("series_id") == "PRS30006032") & (F.col("period") == "Q01")
# MAGIC )
# MAGIC population_by_year = population.select("year", "population")
# MAGIC
# MAGIC focus.join(population_by_year, "year", "left").orderBy("year")
# MAGIC ```