from pathlib import Path
from dotenv import load_dotenv
import os
import pyodbc


# ==========================================
# PROJECT DIRECTORIES
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

OUTPUT_DIR = ROOT / "output" / "opsdb"

BASELINE_DIR = OUTPUT_DIR / "baseline"

CHANGES_DIR = OUTPUT_DIR / "changes"

STATE_DIR = ROOT / "state"

STATE_FILE = STATE_DIR / "opsdb_state.json"


# ==========================================
# ENVIRONMENT VARIABLES
# ==========================================

load_dotenv(ROOT / ".env")


# ==========================================
# DATABRICKS CONFIGURATION
# ==========================================

DATABRICKS_PROFILE = "peachtree-dev"

DATABRICKS_CATALOG = "peachtree_dev"

DATABRICKS_SCHEMA = "landing"

DATABRICKS_VOLUME = "opsdb"

VOLUME_ROOT = (
    f"dbfs:/Volumes/"
    f"{DATABRICKS_CATALOG}/"
    f"{DATABRICKS_SCHEMA}/"
    f"{DATABRICKS_VOLUME}"
)


# ==========================================
# SOURCE TABLE CONFIGURATION
# ==========================================

TABLES = {
    "aircraft": {
        "source": "dbo.Aircraft",
        "primary_key": "TailNumber"
    },
    "airports": {
        "source": "dbo.Airports",
        "primary_key": "AirportCode"
    },
    "flights": {
        "source": "dbo.Flights",
        "primary_key": "FlightID"
    }
}


# ==========================================
# BASELINE EXPECTED ROW COUNTS
# ==========================================

EXPECTED_BASELINE_COUNTS = {
    "aircraft": 529,
    "airports": 253,
    "flights": 274747
}


# ==========================================
# EXTRACTION SETTINGS
# ==========================================

FETCH_BATCH_SIZE = 10000

UPLOAD_MAX_RETRIES = 3

UPLOAD_RETRY_DELAY_SECONDS = 5


# ==========================================
# SQL SERVER CONNECTION
# ==========================================

def odbc_value(value):

    return "{" + value.replace("}", "}}") + "}"


def get_connection_string():

    return (
        f"DRIVER={odbc_value(os.environ['SQL_DRIVER'])};"
        f"SERVER={odbc_value(os.environ['SQL_SERVER'])};"
        f"DATABASE={odbc_value(os.environ['SQL_DATABASE'])};"
        f"UID={odbc_value(os.environ['SQL_USERNAME'])};"
        f"PWD={odbc_value(os.environ['SQL_PASSWORD'])};"
        f"Encrypt={os.environ['SQL_ENCRYPT']};"
        f"TrustServerCertificate="
        f"{os.environ['SQL_TRUST_SERVER_CERTIFICATE']};"
    )


def get_connection():

    return pyodbc.connect(
        get_connection_string(),
        timeout=15,
        autocommit=False
    )


# ==========================================
# LOCAL DIRECTORY INITIALIZATION
# ==========================================

def initialize_directories():

    for directory in [
        BASELINE_DIR,
        CHANGES_DIR,
        STATE_DIR
    ]:

        directory.mkdir(
            parents=True,
            exist_ok=True
        )