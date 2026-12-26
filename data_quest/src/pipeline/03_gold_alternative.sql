-- Databricks notebook source
-- DBTITLE 1,Gold layer overview
-- MAGIC %md
-- MAGIC # Gold layer-SQL alternative
-- MAGIC
-- MAGIC The same two gold tables as `03_gold.ipynb`, written as SQL declarative
-- MAGIC pipeline source instead of PySpark:
-- MAGIC
-- MAGIC | table | grain |
-- MAGIC | --- | --- |
-- MAGIC | `us_population_annual` | one row per year of US population |
-- MAGIC | `bls_observations` | one row per BLS observation, with readable series labels |
-- MAGIC
-- MAGIC Table names, columns, expectations and comments match the PySpark version
-- MAGIC exactly, so the two notebooks are interchangeable: swap the library path in
-- MAGIC `resources/bls_pipeline.pipeline.yml` from `03_gold.ipynb` to
-- MAGIC `03_gold_alternative.ipynb`. Never include both, they define the same
-- MAGIC datasets twice.
-- MAGIC
-- MAGIC No config cell is needed: the pipeline's `dq.catalog`, `dq.silver_schema`
-- MAGIC and `dq.gold_schema` configuration keys (set by the bundle for dev and
-- MAGIC prod) are read with `${...}` interpolation. The answer-query examples for
-- MAGIC the assessment brief live in the last cell of `03_gold.ipynb`.

-- COMMAND ----------

-- DBTITLE 1,us_population_annual
-- MAGIC %md
-- MAGIC ## `us_population_annual`
-- MAGIC
-- MAGIC A straight, curated copy of silver's population table: one row per year,
-- MAGIC just the columns a reader wants. Silver's audit columns (`_loaded_at`,
-- MAGIC `_origin_path`) are ingestion bookkeeping, not analysis data, so they stop
-- MAGIC here.

-- COMMAND ----------

-- DBTITLE 1,us_population_annual (SQL)
-- Curated copy of silver's population table: one row per (year, nation).
CREATE OR REFRESH MATERIALIZED VIEW
  ${dq.catalog}.${dq.gold_schema}.us_population_annual (
    CONSTRAINT year_is_present
      EXPECT (year IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT population_is_positive
      EXPECT (population IS NOT NULL AND population > 0) ON VIOLATION DROP ROW
  )
  COMMENT 'Annual US population, one row per (year, nation), ready for any year-window statistic.'
AS
SELECT year, nation, population
FROM ${dq.catalog}.${dq.silver_schema}.population_annual

-- COMMAND ----------

-- DBTITLE 1,bls_observations
-- MAGIC %md
-- MAGIC ## `bls_observations`
-- MAGIC
-- MAGIC The workhorse table: every BLS observation at its natural grain, one row per
-- MAGIC (series_id, year, period), with the series catalogue joined on so a reader
-- MAGIC never has to know what `PRS30006032` means.
-- MAGIC
-- MAGIC `period` is BLS's own code. `Q01`-`Q04` are the real quarters and get a
-- MAGIC matching `quarter` number (1-4); `Q05` is BLS's annual-average marker, which
-- MAGIC is kept — it's published data — but leaves `quarter` null, so any
-- MAGIC "sum of quarters" question just filters `quarter IS NOT NULL` and never
-- MAGIC counts a year twice.

-- COMMAND ----------

-- DBTITLE 1,bls_observations (SQL)
-- Every BLS observation at natural grain, with readable series labels.
CREATE OR REFRESH MATERIALIZED VIEW
  ${dq.catalog}.${dq.gold_schema}.bls_observations (
    CONSTRAINT series_id_is_present
      EXPECT (series_id IS NOT NULL AND series_id != '') ON VIOLATION DROP ROW,
    CONSTRAINT year_is_plausible
      EXPECT (year BETWEEN 1900 AND 2100) ON VIOLATION DROP ROW,
    CONSTRAINT period_is_quarter_code
      EXPECT (period RLIKE '^Q0[1-5]$') ON VIOLATION DROP ROW
  )
  COMMENT 'BLS series observations at natural grain (series_id, year, period), with human-readable series labels.'
AS
SELECT
  o.series_id,
  s.series_title,
  s.series_description,
  s.sector_name,
  s.measure_text,
  s.class_text,
  s.seasonal_text,
  o.year,
  o.period,
  -- real quarters get a number; the Q05 annual-average marker stays null
  CASE WHEN o.period IN ('Q01', 'Q02', 'Q03', 'Q04')
       THEN CAST(SUBSTRING(o.period, 3, 1) AS INT)
  END AS quarter,
  o.value
FROM ${dq.catalog}.${dq.silver_schema}.pr_observations AS o
LEFT JOIN ${dq.catalog}.${dq.silver_schema}.pr_series_dim AS s
  ON o.series_id = s.series_id