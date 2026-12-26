-- Read-only access for analysts consuming the Gold layer.
--
-- Run once by hand, as a catalog admin, after the pipeline has created its
-- tables -- and after replacing `analysts` with the real group in the
-- workspace.
--
-- The two catalogs are separate environments: data_quest_dev is rebuilt by
-- the dev job, data_quest_prod by the prod job (see databricks.yml). Grant
-- both for a shared dev/prod setup, or only the prod block if dev should
-- stay internal to the data team.

-- DEV ---------------------------------------------------------------
-- Seeing that the catalog exists grants no data by itself.
GRANT USE CATALOG ON CATALOG data_quest_dev TO `analysts`;

-- Everything they need: read-only on all of Gold. One schema-level grant
-- covers every gold table, including tables added later.
-- (Schema names starting with a digit need backticks in SQL.)
GRANT USE SCHEMA ON SCHEMA data_quest_dev.`03_gold` TO `analysts`;
GRANT SELECT ON SCHEMA data_quest_dev.`03_gold` TO `analysts`;

-- PROD --------------------------------------------------------------
-- The same read-only rights on the production Gold schema. Run this
-- block only after the prod job's FIRST run has created its tables (the
-- schemas are made by the workspace setup task).
GRANT USE CATALOG ON CATALOG data_quest_prod TO `analysts`;
GRANT USE SCHEMA ON SCHEMA data_quest_prod.`03_gold` TO `analysts`;
GRANT SELECT ON SCHEMA data_quest_prod.`03_gold` TO `analysts`;

-- Deliberately NOT granted in either environment (analysts only need the
-- answers):
--   anything on 01_bronze / 02_silver (intermediate tables)
--   READ VOLUME on 00_landing.bls_gov (the verbatim raw files)
