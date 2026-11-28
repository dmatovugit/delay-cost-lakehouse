from pathlib import Path
from dotenv import load_dotenv
import os
import pyodbc


# ==========================================
# LOAD ENVIRONMENT VARIABLES
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env")


# ==========================================
# BUILD CONNECTION STRING
# ==========================================

def odbc_value(value):
    return "{" + value.replace("}", "}}") + "}"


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


# ==========================================
# TEST SQL SERVER CONNECTION
# ==========================================

def main():

    connection = None

    try:

        print("Connecting to SQL Server...")

        connection = pyodbc.connect(
            connection_string,
            timeout=15
        )

        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                @@SERVERNAME AS ServerName,
                DB_NAME() AS DatabaseName,
                SERVERPROPERTY('ProductVersion')
                    AS ProductVersion;
        """)

        row = cursor.fetchone()

        print("Connection successful!")
        print(f"Server:   {row.ServerName}")
        print(f"Database: {row.DatabaseName}")
        print(f"Version:  {row.ProductVersion}")

        print("\nOpsDB table counts")
        print("-" * 40)

        tables = [
            "dbo.Aircraft",
            "dbo.Airports",
            "dbo.Flights",
            "dbo.BTSLoadAudit",
            "stg.BTSFlights"
        ]

        for table in tables:

            cursor.execute(
                f"SELECT COUNT_BIG(*) FROM {table}"
            )

            count = cursor.fetchone()[0]

            print(f"{table:25} {count:>10,}")

    except pyodbc.Error as error:

        print("SQL Server connection failed.")
        print(error)
        raise SystemExit(1)

    finally:

        if connection is not None:
            connection.close()


if __name__ == "__main__":
    main()