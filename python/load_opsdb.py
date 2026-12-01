from pathlib import Path
from datetime import date
from decimal import Decimal
from dotenv import load_dotenv
from .state_manager import validate_incremental_load

import argparse
import csv
import os
import uuid
import pyodbc


# ==========================================
# CONFIGURATION
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env")

DATA_DIR = (
    Path.home()
    / "Gambill_Proj1_PeachtreeAir"
    / "data"
    / "filtered"
    / "bts"
)

CARRIER = "OO"
YEAR = 2026
BATCH_SIZE = 5000

EXPECTED_ROWS = {
    1: 66168,
    2: 62073,
    3: 73391,
    4: 73115,
    5: 75994,
    6: 73673
}


# ==========================================
# SQL SERVER CONNECTION
# ==========================================

def odbc_value(value):
    return "{" + value.replace("}", "}}") + "}"


def get_connection():

    connection_string = (
        f"DRIVER={odbc_value(os.environ['SQL_DRIVER'])};"
        f"SERVER={odbc_value(os.environ['SQL_SERVER'])};"
        f"DATABASE={odbc_value(os.environ['SQL_DATABASE'])};"
        f"UID={odbc_value(os.environ['SQL_USERNAME'])};"
        f"PWD={odbc_value(os.environ['SQL_PASSWORD'])};"
        f"Encrypt={os.environ['SQL_ENCRYPT']};"
        f"TrustServerCertificate="
        f"{os.environ['SQL_TRUST_SERVER_CERTIFICATE']};"
    )

    return pyodbc.connect(
        connection_string,
        timeout=15,
        autocommit=False
    )


# ==========================================
# DATA TYPE CONVERSION
# ==========================================

def text_value(value):

    if value is None:
        return None

    value = value.strip()

    return value if value else None


def int_value(value):

    value = text_value(value)

    if value is None:
        return None

    number = Decimal(value)

    if number != number.to_integral_value():
        raise ValueError(f"Invalid integer: {value}")

    return int(number)


def decimal_value(value):

    value = text_value(value)

    return Decimal(value) if value is not None else None


def bit_value(value):

    value = int_value(value)

    if value not in (0, 1, None):
        raise ValueError(f"Invalid BIT value: {value}")

    return value


# ==========================================
# STAGING INSERT
# ==========================================

STAGING_SQL = """
INSERT INTO stg.BTSFlights
(
    FlightDate,
    CarrierCode,
    FlightNumber,
    TailNumber,
    Origin,
    OriginCityName,
    OriginState,
    Destination,
    DestCityName,
    DestState,
    CRSDepTime,
    DepTime,
    CRSArrTime,
    ArrTime,
    DepDelay,
    ArrDelay,
    Cancelled,
    Diverted,
    CarrierDelay,
    WeatherDelay,
    NASDelay,
    SecurityDelay,
    LateAircraftDelay,
    SourceFile,
    LoadBatchID
)
VALUES
(
    ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?
);
"""


def convert_row(row, filename, batch_id, month):

    flight_date = date.fromisoformat(row["FlightDate"])

    if flight_date.year != YEAR or flight_date.month != month:
        raise ValueError(f"Unexpected flight date: {flight_date}")

    if row["Reporting_Airline"] != CARRIER:
        raise ValueError("Unexpected carrier code")

    return (
        flight_date,
        text_value(row["Reporting_Airline"]),
        text_value(row["Flight_Number_Reporting_Airline"]),
        text_value(row["Tail_Number"]),
        text_value(row["Origin"]),
        text_value(row["OriginCityName"]),
        text_value(row["OriginState"]),
        text_value(row["Dest"]),
        text_value(row["DestCityName"]),
        text_value(row["DestState"]),
        int_value(row["CRSDepTime"]),
        int_value(row["DepTime"]),
        int_value(row["CRSArrTime"]),
        int_value(row["ArrTime"]),
        decimal_value(row["DepDelay"]),
        decimal_value(row["ArrDelay"]),
        bit_value(row["Cancelled"]),
        bit_value(row["Diverted"]),
        decimal_value(row["CarrierDelay"]),
        decimal_value(row["WeatherDelay"]),
        decimal_value(row["NASDelay"]),
        decimal_value(row["SecurityDelay"]),
        decimal_value(row["LateAircraftDelay"]),
        filename,
        batch_id
    )


# ==========================================
# LOAD AIRCRAFT
# ==========================================

AIRCRAFT_SQL = """
INSERT INTO dbo.Aircraft
(
    TailNumber
)
SELECT DISTINCT
    s.TailNumber
FROM stg.BTSFlights AS s
WHERE s.LoadBatchID = ?
AND s.TailNumber IS NOT NULL
AND NOT EXISTS
(
    SELECT 1
    FROM dbo.Aircraft AS a
    WHERE a.TailNumber = s.TailNumber
);
"""


# ==========================================
# LOAD AIRPORTS
# ==========================================

AIRPORTS_SQL = """
;WITH AirportSource AS
(
    SELECT
        Origin AS AirportCode,
        OriginCityName AS City,
        OriginState AS StateCode
    FROM stg.BTSFlights
    WHERE LoadBatchID = ?

    UNION ALL

    SELECT
        Destination,
        DestCityName,
        DestState
    FROM stg.BTSFlights
    WHERE LoadBatchID = ?
),
DistinctAirports AS
(
    SELECT
        AirportCode,
        MAX(City) AS City,
        MAX(StateCode) AS StateCode
    FROM AirportSource
    GROUP BY AirportCode
)
INSERT INTO dbo.Airports
(
    AirportCode,
    City,
    StateCode
)
SELECT
    s.AirportCode,
    s.City,
    s.StateCode
FROM DistinctAirports AS s
WHERE NOT EXISTS
(
    SELECT 1
    FROM dbo.Airports AS a
    WHERE a.AirportCode = s.AirportCode
);
"""


# ==========================================
# LOAD FLIGHTS
# ==========================================

FLIGHTS_SQL = """
INSERT INTO dbo.Flights
(
    FlightDate,
    CarrierCode,
    FlightNumber,
    TailNumber,
    Origin,
    Destination,
    CRSDepTime,
    DepTime,
    CRSArrTime,
    ArrTime,
    DepDelay,
    ArrDelay,
    Cancelled,
    Diverted,
    CarrierDelay,
    WeatherDelay,
    NASDelay,
    SecurityDelay,
    LateAircraftDelay
)
SELECT
    FlightDate,
    CarrierCode,
    FlightNumber,
    TailNumber,
    Origin,
    Destination,
    CRSDepTime,
    DepTime,
    CRSArrTime,
    ArrTime,
    DepDelay,
    ArrDelay,
    Cancelled,
    Diverted,
    CarrierDelay,
    WeatherDelay,
    NASDelay,
    SecurityDelay,
    LateAircraftDelay
FROM stg.BTSFlights
WHERE LoadBatchID = ?;
"""


# ==========================================
# LOAD ONE MONTH
# ==========================================

def load_month(month):

    filename = f"{CARRIER}_{YEAR}_{month:02d}.csv"
    filepath = DATA_DIR / filename

    if not filepath.exists():
        raise FileNotFoundError(filepath)

    expected = EXPECTED_ROWS[month]
    batch_id = str(uuid.uuid4())

    connection = get_connection()
    cursor = connection.cursor()

    staged = 0

    print("\n" + "=" * 60)
    print(f"Loading: {filename}")
    print(f"Expected rows: {expected:,}")
    print(f"Batch ID: {batch_id}")
    print("=" * 60)

    try:

        cursor.execute("SET XACT_ABORT ON;")

        # Serialize concurrent loader executions.
        cursor.execute("""
            SET NOCOUNT ON;

            DECLARE @Result INT;

            EXEC @Result = sys.sp_getapplock
                @Resource = 'OpsDB_BTS_Loader',
                @LockMode = 'Exclusive',
                @LockOwner = 'Transaction',
                @LockTimeout = 15000;

            SELECT @Result;
        """)

        if cursor.fetchone()[0] < 0:
            raise RuntimeError("Could not acquire loader lock")

        # Prevent duplicate monthly loads.
        cursor.execute("""
            SELECT COUNT_BIG(*)
            FROM dbo.BTSLoadAudit
            WHERE CarrierCode = ?
            AND DataYear = ?
            AND DataMonth = ?
            AND LoadStatus = 'COMPLETED';
        """, CARRIER, YEAR, month)

        if cursor.fetchone()[0] > 0:

            print("Month already completed. Skipping.")

            connection.rollback()
            return

        # Protect the baseline/incremental sequence.
        cursor.execute("""
            SELECT CHANGE_TRACKING_CURRENT_VERSION();
        """)

        ct_version = cursor.fetchone()[0]

        if month <= 4 and ct_version is not None:
            raise RuntimeError(
                "Baseline requires Change Tracking disabled"
            )

        if month >= 5:

            cursor.execute("""
                SELECT COUNT(*)
                FROM sys.change_tracking_tables
                WHERE object_id IN
                (
                    OBJECT_ID('dbo.Flights'),
                    OBJECT_ID('dbo.Aircraft'),
                    OBJECT_ID('dbo.Airports')
                );
            """)

            if ct_version is None or cursor.fetchone()[0] != 3:
                raise RuntimeError(
                    "Enable Change Tracking on all three tables first"
                )

            state = validate_incremental_load(
                ct_version
            )

            last_sync_version = state["last_sync_version"]

            # Ensure the saved watermark is still valid
            # for every tracked source table.

            for source_table in (
                "dbo.Aircraft",
                "dbo.Airports",
                "dbo.Flights"
            ):

                cursor.execute("""
                    SELECT CHANGE_TRACKING_MIN_VALID_VERSION(
                        OBJECT_ID(?)
                    );
                """, source_table)

                min_valid_version = cursor.fetchone()[0]

                if (
                    min_valid_version is None
                    or last_sync_version < min_valid_version
                ):

                    raise RuntimeError(
                        f"Invalid or expired Change Tracking "
                        f"watermark for {source_table}."
                    )

            print("Incremental loading guardrail: PASSED")

            print(
                f"Last synchronization version: "
                f"{last_sync_version}"
            )

            print(
                f"Current SQL Server version: "
                f"{ct_version}"
            )

        # Check for existing unaudited flight records.
        cursor.execute("""
            SELECT COUNT_BIG(*)
            FROM dbo.Flights
            WHERE CarrierCode = ?
            AND YEAR(FlightDate) = ?
            AND MONTH(FlightDate) = ?;
        """, CARRIER, YEAR, month)

        if cursor.fetchone()[0] != 0:
            raise RuntimeError(
                "Existing flight records found without "
                "a completed monthly audit"
            )

        # Create the audit record.
        cursor.execute("""
            INSERT INTO dbo.BTSLoadAudit
            (
                LoadBatchID,
                SourceFile,
                CarrierCode,
                DataYear,
                DataMonth,
                SourceRows,
                LoadStatus
            )
            VALUES (?, ?, ?, ?, ?, ?, 'STARTED');
        """, batch_id, filename, CARRIER,
             YEAR, month, expected)

        # Stage the CSV in batches.
        cursor.fast_executemany = True

        with filepath.open(
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as source:

            reader = csv.DictReader(source)
            batch = []

            for row in reader:

                batch.append(
                    convert_row(
                        row,
                        filename,
                        batch_id,
                        month
                    )
                )

                if len(batch) >= BATCH_SIZE:

                    cursor.executemany(
                        STAGING_SQL,
                        batch
                    )

                    staged += len(batch)
                    batch.clear()

                    print(f"Staged: {staged:,}")

            if batch:

                cursor.executemany(
                    STAGING_SQL,
                    batch
                )

                staged += len(batch)

        cursor.fast_executemany = False

        # Validate staging row count.
        cursor.execute("""
            SELECT COUNT_BIG(*)
            FROM stg.BTSFlights
            WHERE LoadBatchID = ?;
        """, batch_id)

        actual_staged = cursor.fetchone()[0]

        if actual_staged != expected or staged != expected:
            raise ValueError(
                f"Staging mismatch: "
                f"expected={expected}, "
                f"actual={actual_staged}"
            )

        # Populate parent tables first.
        print("Loading Aircraft...")
        cursor.execute(AIRCRAFT_SQL, batch_id)

        print("Loading Airports...")
        cursor.execute(
            AIRPORTS_SQL,
            batch_id,
            batch_id
        )

        # Populate Flights.
        print("Loading Flights...")
        cursor.execute(FLIGHTS_SQL, batch_id)

        # Reconcile final monthly count.
        cursor.execute("""
            SELECT COUNT_BIG(*)
            FROM dbo.Flights
            WHERE CarrierCode = ?
            AND YEAR(FlightDate) = ?
            AND MONTH(FlightDate) = ?;
        """, CARRIER, YEAR, month)

        inserted = cursor.fetchone()[0]

        if inserted != expected:
            raise ValueError(
                f"Flight count mismatch: "
                f"expected={expected}, "
                f"actual={inserted}"
            )

        # Complete audit in the same transaction.
        cursor.execute("""
            UPDATE dbo.BTSLoadAudit
            SET
                StagedRows = ?,
                InsertedRows = ?,
                LoadStatus = 'COMPLETED',
                CompletedAt = SYSUTCDATETIME()
            WHERE LoadBatchID = ?;
        """, actual_staged, inserted, batch_id)

        connection.commit()

        print(f"Completed: {filename}")
        print(f"Inserted: {inserted:,}")
        print("Transaction committed successfully.")

    except Exception as error:

        connection.rollback()

        print(f"FAILED: {filename}")
        print("Transaction rolled back.")
        print(error)

        raise

    finally:

        cursor.close()
        connection.close()


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--months",
        nargs="+",
        type=int,
        choices=range(1, 7),
        required=True
    )

    args = parser.parse_args()

    for month in args.months:
        load_month(month)

    print("\nRequested monthly loads completed.")


if __name__ == "__main__":
    main()