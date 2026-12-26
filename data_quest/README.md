# data_quest

Pulls two public datasets into Databricks and turns them into clean,
trustworthy answer tables:

* the whole BLS "Productivity and Costs" folder
  (https://download.bls.gov/pub/time.series/pr/), and
* DataUSA annual US population (from their free API).

## The big picture

Raw files land in a Unity Catalog volume; a pipeline then cleans them in
three steps (the "medallion" pattern):

loaders (download) -> 00_landing volume -> 01_bronze (raw tables) ->
02_silver (clean tables) -> 03_gold (the answers)

| path | what it does |
| --- | --- |
| `src/setup/init_setup` | creates the catalog, schemas and landing volume |
| `src/loaders/` | download scripts (safe to re-run; unchanged files are skipped) |
| `src/pipeline/01_bronze` | lands every raw file as a table of plain strings |
| `src/pipeline/02_silver` | cleans, types and deduplicates |
| `src/pipeline/03_gold` | the three answers, each in PySpark and Spark SQL |
| `src/pipeline/04_verification` | prints the answers and double-checks them |
| `resources/` | bundle definitions for the pipeline + daily job |
| `databricks.yml` | bundle settings (targets: dev, prod) |

## Running it end to end

1. Run `src/setup/init_setup` once (creates catalog, schemas, volume).
2. Run the two loaders in `src/loaders/` (they land the raw files).
3. Deploy the bundle: `databricks bundle deploy -t dev` (or the Deployments
   panel).
4. Start an update of the `data_quest_pipeline` pipeline.

The `daily_refresh` job runs all of the above once a day, so new and changed
source files flow through to gold automatically.