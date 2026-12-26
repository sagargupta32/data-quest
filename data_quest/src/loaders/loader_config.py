"""
Settings for both loaders (BLS and DataUSA). Every URL and path they use
lives here, so changing where files land is a one-line edit.
"""

import sys

# Where raw files land: the landing volume in Unity Catalog. The job passes
# catalog, landing schema and volume name as three arguments (see
# resources/bls_daily_job.job.yml), so the same loaders write into
# data_quest_dev or data_quest_prod depending on which target's job is
# running. Run by hand (no arguments), they land in the dev catalog.
CATALOG = sys.argv[1] if len(sys.argv) > 1 else "data_quest_dev"
LANDING_SCHEMA = sys.argv[2] if len(sys.argv) > 2 else "00_landing"
VOLUME_NAME = sys.argv[3] if len(sys.argv) > 3 else "bls_gov"

LANDING_ROOT = f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/{VOLUME_NAME}/"

# DataUSA API: total population by Year and Nation
DATAUSA_API_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1"
    "&drilldowns=Year%2CNation"
    "&locale=en"
    "&measures=Population"
)

POPULATION_TARGET_DIR = LANDING_ROOT + "population_data/"


# BLS "Productivity and Costs" time series
# (https://download.bls.gov/pub/time.series/pr/)
BLS_DOWNLOAD_HOST = "https://download.bls.gov"

# The "pr" folder. We ingest the WHOLE folder, whatever files it happens
# to contain on a given run; nothing is hardcoded.
BLS_FOLDER_PATH = "/pub/time.series/pr/"

BLS_TARGET_DIR = LANDING_ROOT + "time_series_pr/"

# BLS blocks anonymous requests with a 403. Their data access policy
# (https://www.bls.gov/bls/pss.htm) asks automated users to identify
# themselves, so every request we send carries this contact info.
BLS_USER_AGENT = "smsme323@gmail.com"