# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze layer
# MAGIC
# MAGIC Bronze is the raw layer: every file in the `00_landing` volume becomes a
# MAGIC table, one table per source file, with the values exactly as the loaders
# MAGIC saved them.
# MAGIC
# MAGIC Three rules:
# MAGIC
# MAGIC * Everything is a string. BLS pads its values with extra spaces, and
# MAGIC cleaning is silver's job; bronze stays raw so it can always be replayed.
# MAGIC * Only new files are read. Auto Loader remembers which files it has already
# MAGIC processed (its "checkpoint"), so each update only handles new arrivals. A
# MAGIC file BLS re-publishes under the same name gets re-read, and the duplicate
# MAGIC rows that creates are removed again in silver.
# MAGIC * Every row knows where it came from: `_loaded_at` is when the row landed,
# MAGIC `_origin_path` is the source file it came from.
# MAGIC
# MAGIC One gotcha: these cells belong to the pipeline defined in
# MAGIC `resources/bls_pipeline.pipeline.yml`. Running them one by one in a plain
# MAGIC notebook session errors on the `@dp...` decorators. That is expected; start
# MAGIC a pipeline update instead.

# COMMAND ----------

# DBTITLE 1,Layer configuration and shared file readers
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# Row-level checks; these only work inside the pipeline.
expect = dp.expect
expect_or_drop = dp.expect_or_drop
expect_all_or_drop = dp.expect_all_or_drop


def pipeline_conf(key, fallback):
    """Read a pipeline config key, with a fallback for interactive runs.

    The real values come from the bundle (resources/bls_pipeline.pipeline.yml).
    Opened interactively, the keys are absent and Spark Connect raises instead
    of returning the default, hence the try/except.
    """
    try:
        return spark.conf.get(key, fallback)
    except Exception:
        return fallback


# Layer locations.
CATALOG_NAME = pipeline_conf("dq.catalog", "data_quest_dev")
RAW_SCHEMA = pipeline_conf("dq.bronze_schema", "01_bronze")
LANDING_SCHEMA = pipeline_conf("dq.volume_schema", "00_landing")
LANDING_VOLUME = pipeline_conf("dq.volume_name", "bls_gov")

# Landing zone the loaders in src/loaders write into.
LANDING_ROOT = f"/Volumes/{CATALOG_NAME}/{LANDING_SCHEMA}/{LANDING_VOLUME}"
BLS_PR_DIR = f"{LANDING_ROOT}/time_series_pr"
POPULATION_DIR = f"{LANDING_ROOT}/population_data"


def tabbed_file_stream(file_name, schema=None):
    """Auto Loader stream over one tab-separated file in the BLS folder.

    Shared by every BLS table below so they all read the same way: header row
    on, overwritten files re-read (BLS republishes under the same name when
    it revises data), and an exact-filename glob so a stream never picks up a
    neighbouring file.
    """
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.allowOverwrites", "true")
        .option("sep", "\t")
        .option("header", "true")
        .option("pathGlobFilter", file_name)
    )
    if schema is not None:
        reader = reader.schema(schema)
    else:
        # Auto Loader needs a schema location for inference when the stream
        # is defined outside a pipeline; inside one it manages it itself.
        reader = reader.option(
            "cloudFiles.schemaLocation",
            f"{LANDING_ROOT}/_pipeline_state/{file_name}",
        )
    return reader.load(BLS_PR_DIR)


def text_file_stream(file_name):
    """Auto Loader stream over one free-text file inside BLS_PR_DIR, one row per line."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.allowOverwrites", "true")
        .option("pathGlobFilter", file_name)
        .load(BLS_PR_DIR)
        .withColumnRenamed("value", "text_line")
    )

# COMMAND ----------

# DBTITLE 1,Time-series observations
# MAGIC %md
# MAGIC ## Time-series observations
# MAGIC
# MAGIC The folder ships two overlapping exports of the same observations:
# MAGIC `pr.data.0.Current` (which, despite its name, already carries each series'
# MAGIC full history) and the wider `pr.data.1.AllData` dump. Both are landed, but
# MAGIC silver and gold only read `raw_pr_current`, so nothing is ever counted
# MAGIC twice. `raw_pr_full_history` is there for completeness and audit.

# COMMAND ----------

# DBTITLE 1,pr.data.0.Current -> raw_pr_current
# pr.data.* layout, kept all-STRING on purpose: BLS pads values with spaces,
# and trimming/casts are silver's job.
PR_OBSERVATIONS_SCHEMA = StructType(
    [
        StructField("series_id", StringType(), True),
        StructField("year", StringType(), True),
        StructField("period", StringType(), True),
        StructField("value", StringType(), True),
        StructField("footnote_codes", StringType(), True),
    ]
)


@dp.table(
    name=f"{RAW_SCHEMA}.raw_pr_current",
    comment="pr.data.0.Current verbatim, one observation per (series_id, year, period) as published by BLS.",
)
@expect_all_or_drop(
    {
        "valid_series_id": "series_id IS NOT NULL",
        "valid_year": "year IS NOT NULL",
        "valid_period": "period IS NOT NULL",
    }
)
@expect("value_present", "value IS NOT NULL")  # we will still want the record to be in raw zone as it is
def raw_pr_current():
    return (
        tabbed_file_stream("pr.data.0.Current", PR_OBSERVATIONS_SCHEMA)
        .withColumn("_loaded_at", F.current_timestamp())
        .withColumn("_origin_path", F.col("_metadata.file_path"))
    )

# COMMAND ----------

# DBTITLE 1,pr.data.1.AllData -> raw_pr_full_history
@dp.table(
    name=f"{RAW_SCHEMA}.raw_pr_full_history",
    comment="pr.data.1.AllData verbatim, landed for completeness; not read by silver or gold.",
)
def raw_pr_full_history():
    return tabbed_file_stream("pr.data.1.AllData", PR_OBSERVATIONS_SCHEMA).withColumn(
        "_loaded_at", F.current_timestamp()
    )

# COMMAND ----------

# DBTITLE 1,Series catalogue
# MAGIC %md
# MAGIC ## Series catalogue
# MAGIC
# MAGIC `pr.series` describes every `series_id`: the sector/class/measure/duration
# MAGIC it tracks, its base year, and its begin/end coverage. Gold joins these
# MAGIC columns back to the observations to build human-readable series labels.

# COMMAND ----------

# DBTITLE 1,pr.series -> raw_pr_series
# 13 columns in this export of pr.series (newer BLS releases added
# series_title). The file's own header row is space-padded, so pinning the
# schema also keeps the column names clean.
PR_SERIES_CATALOG_SCHEMA = StructType(
    [
        StructField("series_id", StringType(), True),
        StructField("sector_code", StringType(), True),
        StructField("class_code", StringType(), True),
        StructField("measure_code", StringType(), True),
        StructField("duration_code", StringType(), True),
        StructField("seasonal", StringType(), True),
        StructField("base_year", StringType(), True),
        StructField("footnote_codes", StringType(), True),
        StructField("series_title", StringType(), True),
        StructField("begin_year", StringType(), True),
        StructField("begin_period", StringType(), True),
        StructField("end_year", StringType(), True),
        StructField("end_period", StringType(), True),
    ]
)


@dp.table(
    name=f"{RAW_SCHEMA}.raw_pr_series",
    comment="pr.series verbatim, one row of catalogue metadata per series_id.",
)
@expect_or_drop("series_id_present", "series_id IS NOT NULL")
def raw_pr_series():
    return tabbed_file_stream("pr.series", PR_SERIES_CATALOG_SCHEMA).withColumn(
        "_loaded_at", F.current_timestamp()
    )

# COMMAND ----------

# DBTITLE 1,Reference dictionaries
# MAGIC %md
# MAGIC ## Reference dictionaries
# MAGIC
# MAGIC `pr.sector`, `pr.class`, `pr.measure`, `pr.duration`, `pr.seasonal`,
# MAGIC `pr.footnote` and `pr.period` are all two-column `*_code` and `*_text`
# MAGIC lookups. We will rather land each of them with an
# MAGIC inferred schema instead of seven hand-written ones as they are small and fells more like static files.
# MAGIC
# MAGIC Type inference stays off on purpose: codes like `"01"` are zero-padded, and
# MAGIC inferring them to integers would silently break the join against the equally
# MAGIC padded codes in `raw_pr_series`. So these land as STRING as well, and silver
# MAGIC casts only where needed.

# COMMAND ----------

# DBTITLE 1,Lookup files -> raw_pr_<name> tables
REFERENCE_FILES = {
    "pr.sector": "sector code -> sector name",
    "pr.class": "class code -> class name",
    "pr.measure": "measure code -> measure name",
    "pr.duration": "duration code -> duration name",
    "pr.seasonal": "seasonal flag -> label",
    "pr.footnote": "footnote code -> footnote text",
    "pr.period": "period code -> period label (M01..M12, Q01..Q05, ...)",
}


def register_reference_table(file_name, description):
    # one streaming table per lookup file; a small factory instead of the
    # same body copy-pasted seven times
    @dp.table(
        name=f"{RAW_SCHEMA}.raw_pr_{file_name.removeprefix('pr.')}",
        comment=f"{file_name} verbatim -- {description}.",
    )
    def reference_dictionary():
        return tabbed_file_stream(file_name).withColumn("_loaded_at", F.current_timestamp())

    return reference_dictionary


for _file, _description in REFERENCE_FILES.items():
    register_reference_table(_file, _description)

# COMMAND ----------

# DBTITLE 1,Free-text files
# MAGIC %md
# MAGIC ## Free-text files
# MAGIC
# MAGIC `pr.txt` is BLS's field dictionary for this survey -- the document this
# MAGIC pipeline's schemas were written against -- and `pr.contacts` is the survey's
# MAGIC contact page. Neither is tabular, but both are landed one row per line so the
# MAGIC folder's full contents stay queryable and auditable.

# COMMAND ----------

# DBTITLE 1,pr.txt and pr.contacts -> raw_pr_notes, raw_pr_contacts
@dp.table(
    name=f"{RAW_SCHEMA}.raw_pr_notes",
    comment="pr.txt verbatim, one row per line of BLS's PR survey documentation.",
)
def raw_pr_notes():
    return text_file_stream("pr.txt").withColumn("_loaded_at", F.current_timestamp())


@dp.table(
    name=f"{RAW_SCHEMA}.raw_pr_contacts",
    comment="pr.contacts verbatim, one row per line of the PR survey contact page.",
)
def raw_pr_contacts():
    return text_file_stream("pr.contacts").withColumn("_loaded_at", F.current_timestamp())

# COMMAND ----------

# DBTITLE 1,Population snapshots
# MAGIC %md
# MAGIC ## Population snapshots
# MAGIC
# MAGIC The loader in `src/loaders` calls the DataUSA API once a day and writes one
# MAGIC JSON file per day: `population_data_<date>.json`, an array of `Year x Nation`
# MAGIC records. Bronze lands whatever columns the JSON contains; the API owns the
# MAGIC field names. Snapshots from different days overlap, so silver keeps only the
# MAGIC latest row per `Year`.

# COMMAND ----------

# DBTITLE 1,population_data_*.json -> raw_population
@dp.table(
    name=f"{RAW_SCHEMA}.raw_population",
    comment="DataUSA population snapshots -- one row per (Year, Nation) record as returned by the API.",
)
@expect("year_present", "`Year` IS NOT NULL")
def raw_population():
    # each file is one pretty-printed JSON array, so multiLine is required;
    # allowOverwrites handles a re-pulled same-day snapshot. Snapshots overlap
    # by design and get collapsed to one row per year in silver.
    snapshots = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.allowOverwrites", "true")
        .option("pathGlobFilter", "population_data_*.json")
        .load(POPULATION_DIR)
    )
    landing = (
        snapshots.withColumn("_loaded_at", F.current_timestamp())
        # the file name carries the snapshot date; silver uses it as a
        # tie-break when several snapshots land inside one update
        .withColumn("_origin_path", F.col("_metadata.file_path"))
    )

    # The API owns the field names, and one of them ("Nation ID") contains a
    # space, which Delta refuses as a column name. So keep every field and
    # its values untouched, renaming only the characters Delta can't store
    # (spaces etc. become underscores).
    import re

    def delta_safe(name):
        return re.sub(r"[ ,;{}()\n\t=]", "_", name)

    return landing.select(
        [F.col(name).alias(delta_safe(name)) for name in landing.columns]
    )